//! The billing catalog shipped with the multi-tenant SaaS overlay (#359,
//! #619) must load: `KOSHA_BILLING=on` stops every pod at startup otherwise.
//! It also pins the launch prices, so a change to them is a reviewed diff
//! here as well as in the JSON.

use kosha_control::billing::{free_tier_excess, rate, total_cents, Catalog, PlanKind, UsageTotals};

fn catalog() -> Catalog {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../k8s/saas/billing-plans.json");
    let text = std::fs::read_to_string(&path).expect("k8s/saas/billing-plans.json");
    Catalog::parse(&text).expect("valid catalog")
}

/// Cents for `quantity` of `meter` on `plan`, alone.
fn charge(catalog: &Catalog, plan: &str, totals: UsageTotals, meter: &str) -> u64 {
    rate(catalog.plan(plan).unwrap(), &totals, 720)
        .iter()
        .find(|l| l.meter == meter)
        .map_or(0, |l| l.amount_cents)
}

const GB: u64 = 1_000_000_000;
const PB: u64 = 1_000_000 * GB;

#[test]
fn saas_overlay_billing_catalog_parses() {
    let catalog = catalog();
    assert_eq!(catalog.default_plan.as_deref(), Some("unpaid"));
    assert_eq!(catalog.upgrade_plan.as_deref(), Some("launch"));
}

#[test]
fn a_new_tenant_cannot_write_or_search_until_it_adds_a_card() {
    let catalog = catalog();
    let unpaid = catalog.plan("unpaid").unwrap();
    assert_eq!(unpaid.kind, PlanKind::Free);
    let blocked: Vec<String> = free_tier_excess(unpaid, &UsageTotals::default())
        .into_iter()
        .map(|e| e.meter)
        .collect();
    for meter in ["queries", "billable_bytes_written", "stored_bytes"] {
        assert!(blocked.iter().any(|m| m == meter), "{meter} not blocked");
    }
}

#[test]
fn launch_prices() {
    let c = catalog();
    let month = 720;
    // Minimums: launch $8, scale $128, enterprise $2,048.
    for (plan, minimum) in [("launch", 800), ("scale", 12_800), ("enterprise", 204_800)] {
        assert_eq!(c.plan(plan).unwrap().minimum_cents, minimum, "{plan}");
        let lines = rate(c.plan(plan).unwrap(), &UsageTotals::default(), month);
        assert_eq!(total_cents(&lines), minimum, "{plan} with no usage");
    }
    // Storage $0.165 per GB-month: 1 TB stored all month = $165.
    let stored = || UsageTotals {
        stored_byte_hours: 1_000 * GB * month,
        ..Default::default()
    };
    assert_eq!(charge(&c, "launch", stored(), "stored_bytes"), 16_500);
    assert_eq!(charge(&c, "scale", stored(), "stored_bytes"), 16_500);
    assert_eq!(charge(&c, "enterprise", stored(), "stored_bytes"), 22_275);
    // Writes $1.00 per billable GB.
    let written = || UsageTotals {
        billable_bytes_written: 100 * GB,
        ..Default::default()
    };
    assert_eq!(
        charge(&c, "launch", written(), "billable_bytes_written"),
        10_000
    );
    assert_eq!(
        charge(&c, "enterprise", written(), "billable_bytes_written"),
        13_500
    );
    // Queries $0.50 per billable PB.
    let queried = || UsageTotals {
        billable_bytes_queried: 100 * PB,
        ..Default::default()
    };
    assert_eq!(
        charge(&c, "launch", queried(), "billable_bytes_queried"),
        5_000
    );
    assert_eq!(
        charge(&c, "enterprise", queried(), "billable_bytes_queried"),
        6_750
    );
}
