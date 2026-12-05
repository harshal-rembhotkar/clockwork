//! Event-driven virtual clock and timers.
//!
//! [`Instant`] counts nanoseconds since the simulation started. The clock
//! moves only when every task is blocked, and then it jumps straight to the
//! earliest pending timer. Code under simulation must use this module instead
//! of `std::time::Instant` / `SystemTime` / `std::thread::sleep`.

use std::fmt;
use std::future::Future;
use std::ops::{Add, AddAssign, Sub};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::context;
use crate::runtime::{Handle, TimerId};

/// A point in virtual time: nanoseconds since the simulation started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant {
    nanos: u64,
}

impl Instant {
    /// The instant the simulation starts at.
    pub const ZERO: Instant = Instant { nanos: 0 };

    /// The largest representable instant (about 584 years in).
    pub const MAX: Instant = Instant { nanos: u64::MAX };

    /// Creates an instant `nanos` nanoseconds after the start.
    pub const fn from_nanos(nanos: u64) -> Self {
        Self { nanos }
    }

    /// Nanoseconds since the start.
    pub const fn as_nanos(self) -> u64 {
        self.nanos
    }

    /// Time since the start of the simulation.
    pub const fn since_start(self) -> Duration {
        Duration::from_nanos(self.nanos)
    }

    /// Time from `earlier` to `self`, or zero if `earlier` is later.
    pub fn duration_since(self, earlier: Instant) -> Duration {
        Duration::from_nanos(self.nanos.saturating_sub(earlier.nanos))
    }

    /// Time from `earlier` to `self`, or `None` if `earlier` is later.
    pub fn checked_duration_since(self, earlier: Instant) -> Option<Duration> {
        self.nanos
            .checked_sub(earlier.nanos)
            .map(Duration::from_nanos)
    }

    /// `self + duration`, or `None` on overflow.
    pub fn checked_add(self, duration: Duration) -> Option<Instant> {
        let nanos = u64::try_from(duration.as_nanos()).ok()?;
        self.nanos.checked_add(nanos).map(Instant::from_nanos)
    }

    /// `self + duration`, clamped to [`Instant::MAX`].
    pub fn saturating_add(self, duration: Duration) -> Instant {
        self.checked_add(duration).unwrap_or(Instant::MAX)
    }
}

impl Add<Duration> for Instant {
    type Output = Instant;

    /// # Panics
    ///
    /// Panics on overflow.
    fn add(self, duration: Duration) -> Instant {
        self.checked_add(duration)
            .expect("clockwork: overflow when adding a Duration to an Instant")
    }
}

impl AddAssign<Duration> for Instant {
    fn add_assign(&mut self, duration: Duration) {
        *self = *self + duration;
    }
}

impl Sub<Instant> for Instant {
    type Output = Duration;

    /// Saturates at zero, like [`Instant::duration_since`].
    fn sub(self, earlier: Instant) -> Duration {
        self.duration_since(earlier)
    }
}

impl fmt::Display for Instant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}.{:09}s",
            self.nanos / 1_000_000_000,
            self.nanos % 1_000_000_000
        )
    }
}

/// Returns the current virtual time.
///
/// # Panics
///
/// Panics outside a simulation.
pub fn now() -> Instant {
    context::current().now()
}

/// Waits until `duration` of virtual time has passed.
///
/// # Panics
///
/// Panics outside a simulation.
pub fn sleep(duration: Duration) -> Sleep {
    context::current().sleep(duration)
}

/// Waits until the virtual clock reaches `deadline`. Completes immediately if
/// it already has.
///
/// # Panics
///
/// Panics outside a simulation.
pub fn sleep_until(deadline: Instant) -> Sleep {
    context::current().sleep_until(deadline)
}

/// Runs `future`, failing with [`Elapsed`] if it has not completed within
/// `duration` of virtual time. If both are ready at once, the future wins.
///
/// # Panics
///
/// Panics outside a simulation.
pub fn timeout<F: Future>(duration: Duration, future: F) -> Timeout<F> {
    Timeout {
        future: Box::pin(future),
        sleep: sleep(duration),
    }
}

/// Like [`timeout`], with an absolute deadline.
///
/// # Panics
///
/// Panics outside a simulation.
pub fn timeout_at<F: Future>(deadline: Instant, future: F) -> Timeout<F> {
    Timeout {
        future: Box::pin(future),
        sleep: sleep_until(deadline),
    }
}

/// Future returned by [`sleep`] and [`sleep_until`].
///
/// It registers a timer on its first pending poll. Dropping it cancels the
/// timer, and a cancelled timer never advances the clock.
#[must_use = "futures do nothing unless awaited"]
pub struct Sleep {
    handle: Handle,
    deadline: Instant,
    timer: Option<TimerId>,
}

impl Sleep {
    pub(crate) fn new(handle: Handle, deadline: Instant) -> Self {
        Self {
            handle,
            deadline,
            timer: None,
        }
    }

    /// The instant this sleep completes at.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the deadline has been reached.
    pub fn is_elapsed(&self) -> bool {
        self.handle.now() >= self.deadline
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        if this.handle.now() >= this.deadline {
            if let Some(timer) = this.timer.take() {
                this.handle.cancel_timer(timer);
            }
            return Poll::Ready(());
        }
        match this.timer {
            Some(timer) => this.handle.update_timer_waker(timer, cx.waker()),
            None => {
                this.timer = Some(
                    this.handle
                        .register_timer(this.deadline, cx.waker().clone()),
                );
            }
        }
        Poll::Pending
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            self.handle.cancel_timer(timer);
        }
    }
}

impl fmt::Debug for Sleep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep")
            .field("deadline", &self.deadline)
            .field("registered", &self.timer.is_some())
            .finish()
    }
}

/// Future returned by [`timeout`] and [`timeout_at`].
#[must_use = "futures do nothing unless awaited"]
pub struct Timeout<F> {
    future: Pin<Box<F>>,
    sleep: Sleep,
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Poll::Ready(output) = self.future.as_mut().poll(cx) {
            return Poll::Ready(Ok(output));
        }
        let deadline = self.sleep.deadline;
        match Pin::new(&mut self.sleep).poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(Elapsed { deadline })),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<F> fmt::Debug for Timeout<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timeout")
            .field("deadline", &self.sleep.deadline)
            .finish_non_exhaustive()
    }
}

/// Error returned by [`timeout`] when the deadline passes first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elapsed {
    deadline: Instant,
}

impl Elapsed {
    /// The deadline that passed.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
}

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "deadline {} elapsed", self.deadline)
    }
}

impl std::error::Error for Elapsed {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instant_arithmetic() {
        let t = Instant::from_nanos(1_500_000_000);
        assert_eq!(
            t + Duration::from_millis(500),
            Instant::from_nanos(2_000_000_000)
        );
        assert_eq!(t - Instant::ZERO, Duration::from_millis(1500));
        assert_eq!(Instant::ZERO - t, Duration::ZERO);
        assert_eq!(Instant::ZERO.checked_duration_since(t), None);
        assert_eq!(Instant::MAX.checked_add(Duration::from_nanos(1)), None);
        assert_eq!(Instant::MAX.saturating_add(Duration::MAX), Instant::MAX);
        let mut u = Instant::ZERO;
        u += Duration::from_secs(2);
        assert_eq!(u.since_start(), Duration::from_secs(2));
    }

    #[test]
    fn instant_display() {
        assert_eq!(
            Instant::from_nanos(1_000_000_042).to_string(),
            "1.000000042s"
        );
        assert_eq!(Instant::ZERO.to_string(), "0.000000000s");
    }

    #[test]
    #[should_panic(expected = "overflow")]
    fn instant_add_overflow_panics() {
        let _ = Instant::MAX + Duration::from_nanos(1);
    }
}
