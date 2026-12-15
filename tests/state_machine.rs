use rust_inference_gateway::{
    accounting::{Account, Limits, Period},
    money::{MoneyUnits as U, Price, TokenRate},
};

#[test]
fn worked_trace_and_independent_funds_slots() {
    let mut account = Account::new(7, Period(0), Limits::new(1000, 2));
    account.reserve(Period(0), 7, U(300)).unwrap(); // A
    account.reserve(Period(0), 7, U(300)).unwrap(); // B
    assert_eq!(account.snapshot(Period(0)), Some((400, 600, 0, 0)));
    account.settle(Period(0), U(300), U(180)).unwrap();
    account.end_execution().unwrap();
    assert_eq!(account.snapshot(Period(0)), Some((520, 300, 180, 1)));
    // Uncertain B retains both its hold and its slot.
    account.reserve(Period(0), 7, U(300)).unwrap(); // B2
    assert_eq!(account.snapshot(Period(0)), Some((220, 600, 180, 0)));
    account.settle(Period(0), U(300), U(280)).unwrap();
    assert_eq!(account.snapshot(Period(0)), Some((240, 300, 460, 0)));
    account.end_execution().unwrap();
    assert_eq!(account.snapshot(Period(0)), Some((240, 300, 460, 1)));
    account.settle(Period(0), U(300), U(190)).unwrap();
    account.end_execution().unwrap();
    assert_eq!(account.snapshot(Period(0)), Some((350, 0, 650, 2)));
}

#[test]
fn rollover_and_epoch_keep_old_commitments() {
    let mut account = Account::new(7, Period(0), Limits::new(1000, 2));
    account.reserve(Period(0), 7, U(300)).unwrap();
    account.change_generation(7, 8).unwrap();
    assert!(account.reserve(Period(1), 7, U(300)).is_err());
    account.reserve(Period(1), 8, U(300)).unwrap();
    assert!(account.reserve(Period(0), 8, U(1)).is_err());
    assert_eq!(account.snapshot(Period(1)), Some((700, 300, 0, 0)));
    assert!(
        account
            .change_limits(Period(1), 8, Limits::new(299, 1))
            .is_err()
    );
    account.settle(Period(0), U(300), U(180)).unwrap();
    account.end_execution().unwrap();
    assert_eq!(account.snapshot(Period(0)), Some((820, 0, 180, 1)));
    account
        .change_limits(Period(1), 8, Limits::new(300, 1))
        .unwrap();
    assert_eq!(account.snapshot(Period(1)), Some((0, 300, 0, 0)));
}

#[test]
fn price_rounds_once_and_rejects_overflow_and_negative() {
    let price = Price {
        input: TokenRate {
            units: U(1),
            per_tokens: 3,
        },
        output: TokenRate {
            units: U(2),
            per_tokens: 3,
        },
        quantum: U(5),
    };
    assert_eq!(price.cost(1, 7).unwrap(), U(5));
    assert_eq!(price.cost(2, 7).unwrap(), U(10));
    assert!(serde_json::from_str::<U>("-1").is_err());
    let overflow = Price {
        input: TokenRate {
            units: U(u64::MAX),
            per_tokens: 1,
        },
        output: price.output,
        quantum: U(1),
    };
    assert!(overflow.cost(2, 1).is_err());
}

#[test]
fn seeded_operations_match_an_independent_history() {
    use rand::{Rng, SeedableRng, rngs::StdRng};

    for seed in 0..100 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut account = Account::new(1, Period(0), Limits::new(1000, 4));
        let mut history: Vec<(u64, Option<u64>, bool)> = Vec::new();
        for _ in 0..300 {
            let before: u64 = history
                .iter()
                .map(|(hold, charge, _)| charge.unwrap_or(*hold))
                .sum();
            let running = history.iter().filter(|(_, _, ended)| !ended).count() as u32;
            if history.is_empty() || rng.random_bool(0.5) {
                let hold = rng.random_range(1..=300);
                let accepted = account.reserve(Period(0), 1, U(hold)).is_ok();
                assert_eq!(
                    accepted,
                    before + hold <= 1000 && running < 4,
                    "seed {seed}"
                );
                if accepted {
                    history.push((hold, None, false));
                }
            } else {
                let index = rng.random_range(0..history.len());
                let (hold, charge, ended) = &mut history[index];
                if charge.is_none() && rng.random_bool(0.5) {
                    let amount = rng.random_range(0..=*hold);
                    account.settle(Period(0), U(*hold), U(amount)).unwrap();
                    *charge = Some(amount);
                } else if !*ended {
                    account.end_execution().unwrap();
                    *ended = true;
                }
            }
            let held: u64 = history
                .iter()
                .filter(|(_, charge, _)| charge.is_none())
                .map(|v| v.0)
                .sum();
            let settled: u64 = history.iter().filter_map(|v| v.1).sum();
            let active = history.iter().filter(|v| !v.2).count() as u32;
            assert_eq!(
                account.snapshot(Period(0)),
                Some((1000 - held - settled, held, settled, 4 - active)),
                "seed {seed}"
            );
        }
    }
}
