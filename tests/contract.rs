use phasecompass::clock::{ClockConfig, ClockEvidence, DisciplinedClock};
use phasecompass::correlate::TimestampSample;
use phasecompass::servo::{AdjustmentKind, Estimate};
use phasecompass::trace::{migrate_v1_to_v2, TraceEvent, TraceReader, TraceVersion, TraceWriter};
use phasecompass::{ClockDomain, ExchangeKey, LockState, SourceId, Timestamp};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("phasecompass-contract-{name}-{}-{}", std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()))
}

#[test]
fn v1_to_v2_keeps_all_timestamp_values() {
    let input = temp("v1");
    let output = temp("v2");
    let sample = TimestampSample {
        key: ExchangeKey { source: SourceId::ZERO, domain: 0, sequence: 65535, epoch: 0 },
        timestamp_domain: ClockDomain::Simulated,
        t1_master_send: -100, t2_local_receive: 25, t3_local_send: 400, t4_master_receive: 505,
        sync_correction_ns: 4, delay_correction_ns: 7, offset_ns: 8, mean_path_delay_ns: 9, completed_at_ns: 600,
    };
    let mut writer = TraceWriter::create(&input, TraceVersion::V1).unwrap();
    writer.append(&TraceEvent::Sample(sample)).unwrap();
    writer.flush_durable().unwrap();
    migrate_v1_to_v2(&input, &output, SourceId::from_u64(44), 12).unwrap();
    let records = TraceReader::open(&output).unwrap().read_all().unwrap();
    let TraceEvent::Sample(actual) = records[0].event else { panic!() };
    assert_eq!((actual.t1_master_send, actual.t2_local_receive, actual.t3_local_send, actual.t4_master_receive), (-100, 25, 400, 505));
    assert_eq!(actual.key.source, SourceId::from_u64(44));
    assert_eq!(actual.key.epoch, 12);
    let _ = std::fs::remove_file(input); let _ = std::fs::remove_file(output);
}

#[test]
fn clock_evidence_is_bound_to_published_revision() {
    let domain = ClockDomain::Simulated;
    let clock = DisciplinedClock::new(domain, ClockConfig::default());
    let estimate = Estimate { revision: 17, source: SourceId::from_u64(3), election_epoch: 4, offset_ns: 200,
        mean_path_delay_ns: 100, frequency_ppb: 10, error_bound_ns: 50, state: LockState::Locked,
        adjustment: AdjustmentKind::Step, sample_time_ns: 1_000 };
    clock.publish(estimate, Timestamp::new(domain, 1_000)).unwrap();
    let evidence = clock.read(Timestamp::new(domain, 2_000)).unwrap();
    assert_eq!(evidence.estimate_revision, 17);
    assert_eq!(evidence.source, SourceId::from_u64(3));
    assert_eq!(evidence.election_epoch, 4);
}

#[test]
fn persisted_evidence_cannot_reference_an_unflushed_estimate() {
    let domain = ClockDomain::Simulated;
    let clock = DisciplinedClock::new(domain, ClockConfig::default());
    let estimate = Estimate { revision: 21, source: SourceId::from_u64(9), election_epoch: 2, offset_ns: 50,
        mean_path_delay_ns: 7, frequency_ppb: 0, error_bound_ns: 3, state: LockState::Locked,
        adjustment: AdjustmentKind::Step, sample_time_ns: 500 };
    clock.publish(estimate, Timestamp::new(domain, 1_000)).unwrap();

    // Before the durable write is acknowledged, persistence is refused while
    // the ordinary read API keeps its existing behaviour.
    assert!(clock.read_durable(Timestamp::new(domain, 1_500)).is_err());
    assert!(clock.read(Timestamp::new(domain, 1_500)).is_ok());

    clock.mark_estimate_durable(21);
    let evidence = clock.read_durable(Timestamp::new(domain, 1_500)).unwrap();
    assert_eq!(evidence.estimate_revision, 21);
    // Field set and value domain stay identical to the plain read path.
    let plain = clock.read(Timestamp::new(domain, 1_500)).unwrap();
    assert_eq!(evidence, plain);
}

#[test]
fn restoring_an_old_anchor_keeps_the_first_read_monotonic() {
    let domain = ClockDomain::Simulated;
    let clock = DisciplinedClock::new(domain, ClockConfig::default());
    clock
        .publish(
            Estimate { revision: 5, source: SourceId::from_u64(1), election_epoch: 1, offset_ns: 0,
                mean_path_delay_ns: 0, frequency_ppb: 0, error_bound_ns: 1, state: LockState::Locked,
                adjustment: AdjustmentKind::Step, sample_time_ns: 0 },
            Timestamp::new(domain, 1_000),
        )
        .unwrap();
    let last = clock.read(Timestamp::new(domain, 50_000)).unwrap();

    let recovered = ClockEvidence {
        raw: Timestamp::new(domain, 5_000),
        corrected_ns: 5_000,
        error_bound_ns: 1,
        estimate_revision: 5,
        source: SourceId::from_u64(1),
        election_epoch: 1,
        state: LockState::Locked,
    };
    clock
        .restore(
            recovered,
            Timestamp::new(domain, 6_000),
            Estimate { revision: 5, source: SourceId::from_u64(1), election_epoch: 1, offset_ns: 0,
                mean_path_delay_ns: 0, frequency_ppb: 0, error_bound_ns: 1, state: LockState::Locked,
                adjustment: AdjustmentKind::None, sample_time_ns: 0 },
        )
        .unwrap();
    let first = clock.read(Timestamp::new(domain, 6_500)).unwrap();
    assert!(first.corrected_ns >= last.corrected_ns);
}

#[test]
fn concurrent_publishers_and_readers_share_one_coherent_view() {
    use std::sync::Arc;
    use std::thread;

    let domain = ClockDomain::Simulated;
    let clock = Arc::new(DisciplinedClock::new(domain, ClockConfig::default()));
    clock
        .publish(
            Estimate { revision: 1, source: SourceId::from_u64(1), election_epoch: 1, offset_ns: 0,
                mean_path_delay_ns: 0, frequency_ppb: 0, error_bound_ns: 1, state: LockState::Locked,
                adjustment: AdjustmentKind::Step, sample_time_ns: 0 },
            Timestamp::new(domain, 0),
        )
        .unwrap();

    let readers: Vec<_> = (0..3)
        .map(|_| {
            let clock = Arc::clone(&clock);
            thread::spawn(move || {
                let mut high_water = i64::MIN;
                for step in 0..1_000i64 {
                    let evidence = clock.read(Timestamp::new(domain, step * 100)).unwrap();
                    assert!(evidence.corrected_ns >= high_water);
                    high_water = evidence.corrected_ns;
                    // Revision, source and epoch must always describe one estimate.
                    let expected_epoch = if evidence.estimate_revision == 1 { 1 } else { 2 };
                    let expected_source = if evidence.estimate_revision == 1 { 1 } else { 2 };
                    assert_eq!(evidence.election_epoch, expected_epoch);
                    assert_eq!(evidence.source, SourceId::from_u64(expected_source));
                }
            })
        })
        .collect();

    let publisher = {
        let clock = Arc::clone(&clock);
        thread::spawn(move || {
            for revision in 2..=20u64 {
                clock
                    .publish(
                        Estimate { revision, source: SourceId::from_u64(2), election_epoch: 2, offset_ns: 0,
                            mean_path_delay_ns: 0, frequency_ppb: 0, error_bound_ns: 1, state: LockState::Locked,
                            adjustment: AdjustmentKind::Slew, sample_time_ns: revision as i64 * 10_000 },
                        Timestamp::new(domain, revision as i64 * 10_000),
                    )
                    .unwrap();
            }
        })
    };

    publisher.join().unwrap();
    for reader in readers { reader.join().unwrap(); }
}
