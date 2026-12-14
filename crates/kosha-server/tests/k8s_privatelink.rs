//! Keeps the AWS PrivateLink component (`k8s/components/private-link`) and
//! `k8s/saas-privatelink` overlay in step with the #807 contract:
//! - Internal AWS NLB Service with `aws-load-balancer-scheme: internal`,
//!   `aws-load-balancer-nlb-target-type: ip`, and
//!   `aws-load-balancer-proxy-protocol: "*"` targeting the dedicated PROXY v2
//!   port (`private` / 8443).
//! - Golden-file `kustomize build` check when `kustomize` is installed.

use std::path::{Path, PathBuf};
use std::process::Command;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root")
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

#[test]
fn privatelink_component_sets_nlb_and_proxy_protocol_annotations() {
    let root = repo_root();
    let svc = read(&root.join("k8s/components/private-link/service-private-aws.yaml"));
    for expected in [
        "name: kosha-private-aws",
        "service.beta.kubernetes.io/aws-load-balancer-type: external",
        "service.beta.kubernetes.io/aws-load-balancer-nlb-target-type: ip",
        "service.beta.kubernetes.io/aws-load-balancer-scheme: internal",
        "service.beta.kubernetes.io/aws-load-balancer-proxy-protocol: \"*\"",
        "targetPort: private",
    ] {
        assert!(svc.contains(expected), "missing {expected} in:\n{svc}");
    }

    let env_patch = read(&root.join("k8s/components/private-link/private-network-env-patch.yaml"));
    for expected in [
        "name: private",
        "containerPort: 8443",
        "name: KOSHA_PRIVATE_LISTEN_ADDR",
        "value: \"0.0.0.0:8443\"",
    ] {
        assert!(
            env_patch.contains(expected),
            "missing {expected} in:\n{env_patch}"
        );
    }
}

#[test]
fn saas_privatelink_kustomize_matches_golden_nlb_service() {
    let root = repo_root();
    let overlay = root.join("k8s/saas-privatelink");
    let golden = read(&overlay.join("golden-service-private-aws.yaml"));

    let Ok(output) = Command::new("kustomize")
        .arg("build")
        .arg(&overlay)
        .output()
    else {
        // Environments without `kustomize` in PATH still verify the static
        // component test above; CI installs `kustomize` and runs this test.
        return;
    };
    assert!(
        output.status.success(),
        "kustomize build failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rendered = String::from_utf8(output.stdout).expect("UTF-8 kustomize output");
    let docs: Vec<&str> = rendered.split("\n---\n").collect();
    let aws_svc = docs
        .iter()
        .copied()
        .find(|doc| doc.contains("kind: Service") && doc.contains("name: kosha-private-aws"))
        .expect("rendered manifests must contain Service/kosha-private-aws");
    assert_eq!(
        aws_svc.trim(),
        golden.trim(),
        "rendered kosha-private-aws Service drifted from golden-service-private-aws.yaml"
    );

    let query_deploy = docs
        .iter()
        .copied()
        .find(|doc| doc.contains("kind: Deployment") && doc.contains("name: kosha-query"))
        .expect("rendered manifests must contain Deployment/kosha-query");
    assert!(
        query_deploy.contains("KOSHA_PRIVATE_LISTEN_ADDR"),
        "kosha-query Deployment must set KOSHA_PRIVATE_LISTEN_ADDR"
    );
    assert!(
        query_deploy.contains("containerPort: 8443"),
        "kosha-query Deployment must expose containerPort 8443"
    );
}

#[test]
fn terraform_privatelink_module_requires_allowed_principals() {
    let root = repo_root();
    let vars = read(&root.join("deploy/terraform/privatelink/variables.tf"));
    assert!(
        vars.contains("variable \"allowed_principals\""),
        "Terraform module must declare allowed_principals"
    );
    // Ensure `allowed_principals` is required (no `default` inside its block).
    let start = vars
        .find("variable \"allowed_principals\"")
        .expect("allowed_principals block");
    let rest = &vars[start..];
    let next_var = rest[1..]
        .find("\nvariable ")
        .map(|i| i + 1)
        .unwrap_or(rest.len());
    let block = &rest[..next_var];
    assert!(
        !block.contains("default"),
        "allowed_principals must be a required variable (no default):\n{block}"
    );
    assert!(
        block.contains("validation"),
        "allowed_principals must validate non-empty IAM ARNs:\n{block}"
    );
}
