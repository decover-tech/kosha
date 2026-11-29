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
fn unpaid_plan_provides_a_bounded_sandbox_before_card() {
    let catalog = catalog();
    let unpaid = catalog.plan("unpaid").unwrap();
    assert_eq!(unpaid.kind, PlanKind::Free);
    // Fresh tenant with zero usage can index and search immediately (#660).
    assert!(
        free_tier_excess(unpaid, &UsageTotals::default()).is_empty(),
        "new tenant should start under the sandbox allowance"
    );
    // Reaching the sandbox meter allowances triggers free_tier_exceeded.
    const MIB_10: u64 = 10 * 1024 * 1024;
    let over = UsageTotals {
        queries: 1_000,
        billable_bytes_written: MIB_10,
        stored_bytes_latest: MIB_10,
        ..Default::default()
    };
    let blocked: Vec<String> = free_tier_excess(unpaid, &over)
        .into_iter()
        .map(|e| e.meter)
        .collect();
    for meter in ["queries", "billable_bytes_written", "stored_bytes"] {
        assert!(blocked.iter().any(|m| m == meter), "{meter} not capped");
    }
    // Tight per-tenant sandbox quotas bound namespaces, docs, bytes, and QPS.
    assert_eq!(unpaid.limits.namespaces, Some(2));
    assert_eq!(unpaid.limits.docs_per_namespace, Some(1_000));
    assert_eq!(unpaid.limits.bytes_per_namespace, Some(MIB_10));
    assert_eq!(unpaid.limits.qps, Some(5.0));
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

/// Staging (`k8s/stage`) runs billing in Stripe test mode on a cell shared
/// with internal tenants. Its catalog must be the SaaS one minus
/// `default_plan`, so tenants without a billing account stay unbilled while
/// kosha-web signups (put on `unpaid` explicitly) see the real prices.
#[test]
fn stage_catalog_is_saas_without_default_plan() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let read = |p: &str| -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(root.join(p)).expect(p)).expect(p)
    };
    let stage_text = std::fs::read_to_string(root.join("k8s/stage/billing-plans.json")).unwrap();
    let stage = Catalog::parse(&stage_text).expect("valid stage catalog");
    assert_eq!(stage.default_plan, None);
    assert_eq!(stage.upgrade_plan.as_deref(), Some("launch"));

    let mut saas = read("k8s/saas/billing-plans.json");
    saas.as_object_mut().unwrap().remove("default_plan");
    assert_eq!(read("k8s/stage/billing-plans.json"), saas);
}
