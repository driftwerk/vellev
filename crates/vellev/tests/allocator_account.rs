//! The node's allocator tells each thread's account what it gives out and
//! takes back (node memory note, M6b).

use vellev::allocator::Allocator;
use vellev_storage::account::Account;

#[global_allocator]
static ALLOCATOR: Allocator = Allocator::new();

const BIG: isize = 1 << 20;

#[test]
fn what_is_given_out_and_taken_back_is_booked_at_its_size() {
    let account = Account::new();
    account.during(|| {
        // A size between jemalloc's classes is booked as the class given.
        let mut held: Vec<u8> = Vec::with_capacity(BIG as usize + 1);
        assert_eq!(account.held(), BIG + BIG / 4);
        held.reserve_exact(2 * BIG as usize);
        assert_eq!(account.held(), 2 * BIG);
        let zeroed = vec![0u8; BIG as usize];
        assert_eq!(account.held(), 3 * BIG);
        drop((held, zeroed));
        assert_eq!(account.held(), 0);
    });
}
