use crate::error::{Error, Result};
use crate::servo::{AdjustmentKind, Estimate};
use crate::types::{ClockDomain, LockState, SourceId, Timestamp};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::RwLock;

#[derive(Clone, Debug)]
pub struct ClockConfig {
    pub max_slew_ppb: i64,
    pub max_step_ns: i64,
    pub free_run_error_ppb: u64,
}

impl Default for ClockConfig {
    fn default() -> Self { Self { max_slew_ppb: 500_000, max_step_ns: 10_000_000_000, free_run_error_ppb: 100_000 } }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClockEvidence {
    pub raw: Timestamp,
    pub corrected_ns: i64,
    pub error_bound_ns: u64,
    pub estimate_revision: u64,
    pub source: SourceId,
    pub election_epoch: u64,
    pub state: LockState,
}

#[derive(Clone, Copy, Debug)]
struct Anchor {
    raw_ns: i64,
    corrected_ns: i64,
    frequency_ppb: i64,
    estimate: Estimate,
    published_at_ns: i64,
}

/// Immutable, internally consistent view of the clock for one observation.
///
/// Every field that [`ClockEvidence`] projects — the raw timestamp, the
/// corrected value, the error bound, the source, the election epoch and the
/// estimate revision — is derived from this single snapshot. A snapshot is
/// taken under the anchor lock, so a concurrent publish can never interleave a
/// new estimate between the corrected value and the evidence fields.
#[derive(Clone, Copy, Debug)]
struct ClockSnapshot {
    raw: Timestamp,
    corrected_ns: i64,
    error_bound_ns: u64,
    estimate: Estimate,
}

impl ClockSnapshot {
    fn into_evidence(self) -> ClockEvidence {
        ClockEvidence {
            raw: self.raw,
            corrected_ns: self.corrected_ns,
            error_bound_ns: self.error_bound_ns,
            estimate_revision: self.estimate.revision,
            source: self.estimate.source,
            election_epoch: self.estimate.election_epoch,
            state: self.estimate.state,
        }
    }
}

/// Disciplined clock safe for concurrent publication and observation.
///
/// The anchor is guarded by an [`RwLock`] so any number of readers can capture
/// a coherent [`ClockSnapshot`] while a publish swaps the anchor atomically.
/// The monotonic high-water mark and the durable revision watermark live in
/// atomics, which keeps every read globally monotonic even when reads race each
/// other. All public methods take `&self`, so a clock can be shared across
/// threads behind a shared reference.
pub struct DisciplinedClock {
    config: ClockConfig,
    domain: ClockDomain,
    anchor: RwLock<Option<Anchor>>,
    last_output_ns: AtomicI64,
    durable_revision: AtomicU64,
}

impl DisciplinedClock {
    pub fn new(domain: ClockDomain, config: ClockConfig) -> Self {
        Self {
            config,
            domain,
            anchor: RwLock::new(None),
            last_output_ns: AtomicI64::new(i64::MIN),
            durable_revision: AtomicU64::new(0),
        }
    }

    pub fn publish(&self, estimate: Estimate, raw_now: Timestamp) -> Result<()> {
        if raw_now.domain != self.domain { return Err(Error::DomainMismatch); }
        if estimate.offset_ns.unsigned_abs() > self.config.max_step_ns as u64 && estimate.adjustment == AdjustmentKind::Step {
            return Err(Error::InvalidData("step exceeds configured safety limit".into()));
        }
        let mut anchor = self.anchor.write().unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous_now = anchor.map(|current| corrected_at(current, raw_now.nanos));
        let desired = raw_now.nanos.saturating_sub(estimate.offset_ns);
        let corrected = match (previous_now, estimate.adjustment) {
            (None, _) | (_, AdjustmentKind::Step) => desired,
            (Some(current), AdjustmentKind::Slew) => current,
            (Some(current), AdjustmentKind::None) => current,
        };
        let frequency_ppb = estimate.frequency_ppb.clamp(-self.config.max_slew_ppb, self.config.max_slew_ppb);
        // The whole swap happens inside the write lock: no read can observe a
        // state where the corrected anchor no longer matches its estimate.
        *anchor = Some(Anchor {
            raw_ns: raw_now.nanos,
            corrected_ns: corrected,
            frequency_ppb,
            estimate,
            published_at_ns: raw_now.nanos,
        });
        Ok(())
    }

    pub fn read(&self, raw_now: Timestamp) -> Result<ClockEvidence> {
        Ok(self.snapshot(raw_now)?.into_evidence())
    }

    /// Read evidence that is allowed to be persisted.
    ///
    /// Returns [`Error::EstimateNotDurable`] when the snapshot is bound to an
    /// estimate that has not yet been marked durable via
    /// [`DisciplinedClock::mark_estimate_durable`]. Durable evidence therefore
    /// can only ever reference an estimate that has already been flushed.
    pub fn read_durable(&self, raw_now: Timestamp) -> Result<ClockEvidence> {
        let snapshot = self.snapshot(raw_now)?;
        if snapshot.estimate.revision > self.durable_revision.load(Ordering::Acquire) {
            return Err(Error::EstimateNotDurable { revision: snapshot.estimate.revision });
        }
        Ok(snapshot.into_evidence())
    }

    /// Record that every estimate up to `revision` has been durably written.
    ///
    /// The watermark only advances; re-marking an older revision never lowers
    /// it, so durability cannot be revoked by a stale acknowledgement.
    pub fn mark_estimate_durable(&self, revision: u64) {
        self.durable_revision.fetch_max(revision, Ordering::AcqRel);
    }

    /// Highest estimate revision confirmed durable so far.
    pub fn durable_revision(&self) -> u64 { self.durable_revision.load(Ordering::Acquire) }

    pub fn restore(&self, evidence: ClockEvidence, raw_now: Timestamp, estimate: Estimate) -> Result<()> {
        if evidence.raw.domain != self.domain || raw_now.domain != self.domain { return Err(Error::DomainMismatch); }
        if evidence.estimate_revision != estimate.revision {
            return Err(Error::InvalidData("anchor revision differs from estimate".into()));
        }
        let elapsed = raw_now.nanos.saturating_sub(evidence.raw.nanos).max(0);
        let restored_corrected = evidence.corrected_ns.saturating_add(elapsed);
        let frequency_ppb = estimate.frequency_ppb.clamp(-self.config.max_slew_ppb, self.config.max_slew_ppb);
        let mut anchor = self.anchor.write().unwrap_or_else(|poisoned| poisoned.into_inner());
        *anchor = Some(Anchor {
            raw_ns: raw_now.nanos,
            corrected_ns: restored_corrected,
            frequency_ppb,
            estimate,
            published_at_ns: raw_now.nanos,
        });
        drop(anchor);
        // An older restored anchor must never move the clock backwards: the
        // high-water mark keeps the greatest value this clock has ever output,
        // including observations made before the restore.
        self.advance_high_water(restored_corrected);
        Ok(())
    }

    /// Capture one internally consistent snapshot and enforce monotonicity.
    fn snapshot(&self, raw_now: Timestamp) -> Result<ClockSnapshot> {
        if raw_now.domain != self.domain { return Err(Error::DomainMismatch); }
        let guard = self.anchor.read().unwrap_or_else(|poisoned| poisoned.into_inner());
        let anchor = (*guard).ok_or(Error::NoEstimate)?;
        let calculated = corrected_at(anchor, raw_now.nanos);
        let elapsed = raw_now.nanos.saturating_sub(anchor.published_at_ns).max(0) as u64;
        let extra_error = if anchor.estimate.state == LockState::Holdover || anchor.estimate.state == LockState::FreeRun {
            ((elapsed as u128 * self.config.free_run_error_ppb as u128) / 1_000_000_000) as u64
        } else {
            0
        };
        let error_bound_ns = anchor.estimate.error_bound_ns.saturating_add(extra_error);
        let estimate = anchor.estimate;
        drop(guard);
        let corrected_ns = self.advance_high_water(calculated);
        Ok(ClockSnapshot { raw: raw_now, corrected_ns, error_bound_ns, estimate })
    }

    /// Raise the monotonic high-water mark and return the value to output.
    ///
    /// The compare-and-exchange loop makes concurrent reads agree on one
    /// global order: the returned value is never smaller than any value
    /// returned by an earlier read, even when two readers race.
    fn advance_high_water(&self, candidate: i64) -> i64 {
        let mut current = self.last_output_ns.load(Ordering::Acquire);
        loop {
            let next = candidate.max(current);
            match self.last_output_ns.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return next,
                Err(observed) => current = observed,
            }
        }
    }

    #[cfg(test)]
    fn current_revision(&self) -> Option<u64> {
        self.anchor.read().unwrap().map(|anchor| anchor.estimate.revision)
    }
}

fn corrected_at(anchor: Anchor, raw_ns: i64) -> i64 {
    let elapsed = raw_ns.saturating_sub(anchor.raw_ns);
    let frequency_delta = ((elapsed as i128 * anchor.frequency_ppb as i128) / 1_000_000_000)
        .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
    anchor.corrected_ns.saturating_add(elapsed).saturating_sub(frequency_delta)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::thread;

    fn estimate(offset: i64, adjustment: AdjustmentKind) -> Estimate {
        Estimate { revision: 1, source: SourceId::from_u64(1), election_epoch: 1, offset_ns: offset,
            mean_path_delay_ns: 10, frequency_ppb: 0, error_bound_ns: 5,
            state: LockState::Locked, adjustment, sample_time_ns: 0 }
    }

    fn revisioned(revision: u64, source: u64, epoch: u64, offset: i64, adjustment: AdjustmentKind) -> Estimate {
        Estimate { revision, source: SourceId::from_u64(source), election_epoch: epoch, offset_ns: offset,
            mean_path_delay_ns: 10, frequency_ppb: 0, error_bound_ns: 5,
            state: LockState::Locked, adjustment, sample_time_ns: 0 }
    }

    #[test]
    fn negative_correction_never_makes_reads_go_backwards() {
        let domain = ClockDomain::Simulated;
        let clock = DisciplinedClock::new(domain, ClockConfig::default());
        clock.publish(estimate(100, AdjustmentKind::Step), Timestamp::new(domain, 1_000)).unwrap();
        let first = clock.read(Timestamp::new(domain, 2_000)).unwrap();
        clock.publish(estimate(10_000, AdjustmentKind::Slew), Timestamp::new(domain, 2_000)).unwrap();
        let second = clock.read(Timestamp::new(domain, 2_001)).unwrap();
        assert!(second.corrected_ns >= first.corrected_ns);
    }

    #[test]
    fn clock_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<DisciplinedClock>();
    }

    #[test]
    fn concurrent_reads_see_atomic_snapshots_and_stay_monotonic() {
        let domain = ClockDomain::Simulated;
        let clock = Arc::new(DisciplinedClock::new(domain, ClockConfig::default()));
        clock.publish(revisioned(1, 1, 1, 0, AdjustmentKind::Step), Timestamp::new(domain, 0)).unwrap();

        let readers: Vec<_> = (0..4)
            .map(|_| {
                let clock = Arc::clone(&clock);
                thread::spawn(move || {
                    let mut last = i64::MIN;
                    let mut observed = 0usize;
                    for step in 0..2_000u64 {
                        let now = (step as i64).saturating_mul(1_000);
                        let evidence = clock.read(Timestamp::new(domain, now)).unwrap();
                        // All identity fields must come from the same estimate:
                        // a mixed revision would pick a source/epoch that no
                        // published estimate revision actually carries.
                        let bound = match evidence.estimate_revision {
                            1 => (SourceId::from_u64(1), 1u64),
                            _ => (SourceId::from_u64(2), 2u64),
                        };
                        assert_eq!(evidence.source, bound.0);
                        assert_eq!(evidence.election_epoch, bound.1);
                        assert!(evidence.corrected_ns >= last);
                        last = evidence.corrected_ns;
                        observed += 1;
                    }
                    observed
                })
            })
            .collect();

        let publisher = {
            let clock = Arc::clone(&clock);
            thread::spawn(move || {
                let mut revisions = HashSet::new();
                for revision in 2..=40u64 {
                    clock
                        .publish(
                            revisioned(revision, 2, 2, 0, AdjustmentKind::Slew),
                            Timestamp::new(domain, revision as i64 * 50_000),
                        )
                        .unwrap();
                    revisions.insert(revision);
                }
                revisions
            })
        };

        let total: usize = readers.into_iter().map(|handle| handle.join().unwrap()).sum();
        assert_eq!(total, 4 * 2_000);
        let published = publisher.join().unwrap();
        assert_eq!(published.len(), 39);
        // The final anchor must be exactly the last published revision.
        assert_eq!(clock.current_revision(), Some(40));
    }

    #[test]
    fn durable_reads_require_a_durably_written_estimate() {
        let domain = ClockDomain::Simulated;
        let clock = DisciplinedClock::new(domain, ClockConfig::default());
        clock.publish(revisioned(7, 3, 4, 100, AdjustmentKind::Step), Timestamp::new(domain, 1_000)).unwrap();

        // Plain reads keep working regardless of durability.
        assert!(clock.read(Timestamp::new(domain, 2_000)).is_ok());
        let durable_error = clock.read_durable(Timestamp::new(domain, 2_000)).unwrap_err();
        assert!(matches!(durable_error, Error::EstimateNotDurable { revision: 7 }));
        assert_eq!(clock.durable_revision(), 0);

        clock.mark_estimate_durable(7);
        assert_eq!(clock.durable_revision(), 7);
        let evidence = clock.read_durable(Timestamp::new(domain, 3_000)).unwrap();
        assert_eq!(evidence.estimate_revision, 7);

        // A newer estimate is blocked until it is flushed too.
        clock.publish(revisioned(8, 3, 4, 100, AdjustmentKind::Slew), Timestamp::new(domain, 3_000)).unwrap();
        assert!(matches!(
            clock.read_durable(Timestamp::new(domain, 4_000)),
            Err(Error::EstimateNotDurable { revision: 8 })
        ));
        clock.mark_estimate_durable(8);
        assert!(clock.read_durable(Timestamp::new(domain, 4_000)).is_ok());

        // A stale acknowledgement cannot roll the durable watermark backwards.
        clock.mark_estimate_durable(3);
        assert_eq!(clock.durable_revision(), 8);
    }

    #[test]
    fn first_read_after_old_anchor_restore_does_not_go_backwards() {
        let domain = ClockDomain::Simulated;
        let clock = DisciplinedClock::new(domain, ClockConfig::default());
        clock.publish(revisioned(1, 1, 1, 0, AdjustmentKind::Step), Timestamp::new(domain, 1_000)).unwrap();
        let before = clock.read(Timestamp::new(domain, 10_000)).unwrap();
        assert!(before.corrected_ns >= 10_000);

        // Restore an older anchor whose extrapolated value trails the output
        // already observed on this clock.
        let stale = ClockEvidence {
            raw: Timestamp::new(domain, 2_000),
            corrected_ns: 2_000,
            error_bound_ns: 5,
            estimate_revision: 1,
            source: SourceId::from_u64(1),
            election_epoch: 1,
            state: LockState::Locked,
        };
        clock
            .restore(stale, Timestamp::new(domain, 3_000), revisioned(1, 1, 1, 0, AdjustmentKind::None))
            .unwrap();
        let after = clock.read(Timestamp::new(domain, 3_500)).unwrap();
        assert!(after.corrected_ns >= before.corrected_ns);

        // Once raw time overtakes the old high-water mark, normal extrapolation
        // resumes and still never moves backwards.
        let later = clock.read(Timestamp::new(domain, 20_000)).unwrap();
        assert!(later.corrected_ns >= after.corrected_ns);
    }
}
