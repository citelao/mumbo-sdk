//! A sliding anti-replay window tracking which peer nonces have been accepted.
//!
//! The approach is similar to the anti-replay window of IPsec (RFC 4303 section 3.4.3). The
//! highest accepted nonce is tracked (the top), along with a 64-bit window: one bit for the top
//! and one for each of the 63 nonces before it. A nonce older than the window must be rejected.
//! A nonce is accepted either by marking its bit in the window, or by raising the top and
//! shifting the window with it.
//!
//! Only the low byte of a packet's 128-bit nonce is sent, so the receiver has 256 candidates to
//! choose from when reconstructing the full nonce. We split these as the top, the 63 behind it
//! and the 192 ahead of it, so each byte reconstructs to a single nonce to try.
//!
//! This diverges from Mumble's replay check (`CryptStateOCB2.cpp`), which has at least two odd
//! behaviors. First, it accepts only 29 behind and 128 ahead, or 127 ahead when the gap crosses
//! a rollover of the low byte from 0xff to 0x00. Second, it keeps a table of the second nonce
//! byte last accepted per low byte, but the table starts zeroed. On a stream whose second nonce
//! byte is zero, the first lost or reordered packet leaves every later packet refused as a
//! replay.
//!
//! Nothing on the wire depends on the anti-replay behavior; it is local to the receiver.

/// Nonces the window covers: the top and the 63 below it.
pub(super) const WINDOW: u32 = u64::BITS;

/// How far ahead of the top a low byte can name a nonce: every value the window does not use.
const REACH: u128 = 256 - WINDOW as u128;

#[derive(Debug, Clone)]
pub(super) struct ReplayWindow {
    /// The highest nonce accepted so far.
    top: u128,
    /// Bitmap of accepted nonces up to and including top.
    /// Bit `k` is set once the nonce `top - k` has been accepted; bit 0 is the top itself.
    seen: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Arrival {
    /// A new top. `skipped` counts nonces between the old top and new top that never arrived.
    Ahead { skipped: u8 },
    /// Accepted a late nonce that was within the ReplayWindow.
    Late,
}

impl ReplayWindow {
    /// Starts with `seed` and the 63 nonces below it marked accepted: a sender increments
    /// before it encrypts, so no packet exists at or below the seed.
    pub(super) fn new(seed: u128) -> Self {
        Self {
            top: seed,
            seen: u64::MAX,
        }
    }

    #[cfg(test)]
    pub(super) fn top(&self) -> u128 {
        self.top
    }

    /// Reconstructs a packet's full 16-byte nonce from the low byte sent with it.
    ///
    /// The 256 possible reconstructions are split into three cases:
    /// - 63 nonces below top (late packets due to reordering)
    /// - top itself, when low_byte matches the low byte of the highest accepted nonce
    /// - 192 nonces after top (`top+1` nominally, larger skip if drops or reordering happen)
    ///
    /// Returns `None` if the nonce falls within the replay window and was already accepted.
    pub(super) fn nonce_for(&self, low_byte: u8) -> Option<u128> {
        // How far behind `top` the received low byte is, modulo 256. 0 means top itself.
        let behind = (self.top as u8).wrapping_sub(low_byte);

        // Up to 63 behind is within the replay window.
        if u32::from(behind) < WINDOW {
            // Inside the replay window, check if the nonce was already accepted.
            let already_accepted = (self.seen >> behind) & 1 == 1;
            if already_accepted {
                return None;
            }
            // Otherwise reconstruct the full late nonce.
            Some(self.top.wrapping_sub(behind.into()))
        } else {
            // Outside the replay window, so assume it is ahead of `top` instead.
            // Low bytes repeat every 256 nonces: e.g. 251 behind is 5 ahead.
            // If the packet is actually older, the incorrect nonce will fail during tag
            // authentication.
            let ahead = 256 - u128::from(behind);
            Some(self.top.wrapping_add(ahead))
        }
    }

    /// Accepts a nonce reconstructed by [`Self::nonce_for`]. Should only be called after the
    /// nonce has been authenticated by verifying the tag.
    pub(super) fn accept(&mut self, nonce: u128) -> Arrival {
        let ahead = nonce.wrapping_sub(self.top);
        if (1..=REACH).contains(&ahead) {
            self.advance(ahead);
            self.seen |= 1;
            Arrival::Ahead {
                skipped: (ahead - 1) as u8,
            }
        } else {
            let behind = self.top.wrapping_sub(nonce);
            debug_assert!(behind < WINDOW.into(), "not a nonce `nonce_for` returned");
            self.seen |= 1 << behind;
            Arrival::Late
        }
    }

    /// The peer says the last nonce it used is `last_sent`. Raises the top to it and returns
    /// how many nonces that skipped, none of them received yet.
    ///
    /// The top is never lowered: that would let nonces already accepted be accepted again.
    pub(super) fn resync(&mut self, last_sent: u128) -> u128 {
        let ahead = last_sent.wrapping_sub(self.top);
        // The counter wraps, so the further half of the nonce space counts as behind.
        if ahead > u128::MAX / 2 {
            return 0;
        }
        self.advance(ahead);
        ahead
    }

    /// Moves the top `n` nonces ahead. None of those it passes, the new top included, has
    /// been accepted.
    fn advance(&mut self, n: u128) {
        self.seen = u32::try_from(n)
            .ok()
            .and_then(|n| self.seen.checked_shl(n))
            .unwrap_or(0);
        self.top = self.top.wrapping_add(n);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn a_new_window_refuses_the_seed_and_the_63_nonces_below_it() {
        let window = ReplayWindow::new(200);
        for nonce in 137..=200 {
            assert_eq!(window.nonce_for(nonce), None, "nonce {nonce}");
        }
    }

    #[test]
    fn every_byte_names_one_nonce_from_63_behind_to_192_ahead() {
        // Every low byte of the top against every byte on the wire.
        for top in 0x5000..0x5100u128 {
            let mut window = ReplayWindow::new(top - 192);
            window.accept(top); // Only the top is accepted.
            for low in 0..=255u8 {
                let behind = (top as u8).wrapping_sub(low);
                let expected = match behind {
                    0 => None,
                    1..=63 => Some(top - u128::from(behind)),
                    _ => Some(top + 256 - u128::from(behind)),
                };
                assert_eq!(
                    window.nonce_for(low),
                    expected,
                    "top {top:#x}, byte {low:#x}"
                );
            }
        }
    }

    #[test]
    fn a_nonce_is_accepted_once() {
        let mut window = ReplayWindow::new(100);
        assert_eq!(window.accept(102), Arrival::Ahead { skipped: 1 });
        assert_eq!(window.nonce_for(102), None);
        assert_eq!(window.nonce_for(101), Some(101));
        assert_eq!(window.accept(101), Arrival::Late);
        assert_eq!(window.nonce_for(101), None);
    }

    #[test]
    fn a_jump_shifts_the_window() {
        let mut window = ReplayWindow::new(100);
        window.accept(101);
        assert_eq!(window.accept(164), Arrival::Ahead { skipped: 62 });
        assert_eq!(window.nonce_for(101), None, "63 behind, accepted");
        assert_eq!(window.nonce_for(102), Some(102), "62 behind, open");
        assert_eq!(
            window.nonce_for(100),
            Some(356),
            "64 behind reads as 192 ahead"
        );

        // A jump of the whole width leaves every slot below the top open.
        let mut window = ReplayWindow::new(100);
        window.accept(164);
        assert_eq!(window.nonce_for(101), Some(101));
    }

    #[test]
    fn the_counter_wraps() {
        let mut window = ReplayWindow::new(u128::MAX);
        assert_eq!(window.nonce_for(0x00), Some(0));
        assert_eq!(window.accept(0), Arrival::Ahead { skipped: 0 });
        assert_eq!(window.nonce_for(0xff), None, "one behind, across the wrap");
    }

    #[test]
    fn a_resync_at_or_behind_the_top_changes_nothing() {
        let mut window = ReplayWindow::new(100);
        window.accept(110);
        window.accept(105);
        // The top, an accepted nonce, an open one, the last the window covers, and one below it.
        for last_sent in [110, 105, 104, 47, 46] {
            assert_eq!(window.resync(last_sent), 0);
            assert_eq!(window.top(), 110);
            assert_eq!(window.nonce_for(105), None, "accepted stays accepted");
            assert_eq!(window.nonce_for(104), Some(104), "open stays open");
        }
    }

    #[test]
    fn a_resync_ahead_shifts_the_window() {
        let mut window = ReplayWindow::new(100);
        window.accept(101);
        window.accept(103);
        assert_eq!(window.resync(106), 3);
        assert_eq!(window.top(), 106);
        assert_eq!(window.nonce_for(106), Some(106), "not yet received");
        assert_eq!(window.nonce_for(102), Some(102), "still open");
        assert_eq!(window.nonce_for(103), None, "still accepted");
    }

    /// Checked against a model: the set of every nonce accepted.
    #[test]
    fn a_reordered_stream_with_duplicates_accepts_each_nonce_once() {
        let mut window = ReplayWindow::new(1000);
        let mut accepted: HashSet<u128> = (937..=1000).collect();
        for i in 0..10_000u128 {
            // A fixed scramble of offsets, from 69 behind the top to 10 ahead of it.
            let nonce = window.top() + i * 37 % 80 - 69;
            let in_window = nonce + 64 > window.top();
            let fresh = window.nonce_for(nonce as u8) == Some(nonce);
            assert_eq!(
                fresh,
                in_window && !accepted.contains(&nonce),
                "nonce {nonce}"
            );
            if fresh {
                window.accept(nonce);
                accepted.insert(nonce);
            }
        }
    }
}
