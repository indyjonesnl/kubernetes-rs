//! `--iptables-masquerade-bit` (iptables/proxier.go:263-265:
//! `masqueradeValue := 1 << uint(masqueradeBit)`).

use kubernetes_rs_kube_proxy::iptables::IptablesManager;

fn rules(bit: Option<u32>) -> String {
    let mut mgr = IptablesManager::for_testing(true);
    if let Some(bit) = bit {
        mgr.set_masquerade_bit(bit);
    }
    mgr.build_proxier_rules(
        &Default::default(),
        &Default::default(),
        &Default::default(),
        "n",
    )
    .0
}

#[test]
fn default_bit_is_14() {
    let r = rules(None);
    assert!(
        r.contains("-A KUBE-MARK-MASQ -j MARK --or-mark 0x4000"),
        "{r}"
    );
}

#[test]
fn custom_bit_changes_mark_in_every_rule() {
    let r = rules(Some(15));
    for expected in [
        "-A KUBE-MARK-MASQ -j MARK --or-mark 0x8000",
        "-A KUBE-POSTROUTING -m mark ! --mark 0x8000/0x8000 -j RETURN",
        "-A KUBE-POSTROUTING -j MARK --xor-mark 0x8000",
    ] {
        assert!(r.contains(expected), "missing {expected:?} in\n{r}");
    }
    assert!(!r.contains("0x4000"), "{r}");
}

/// `KUBE-POSTROUTING` (iptables/proxier.go) masquerades what carries the mark.
#[test]
fn postrouting_masquerades_marked_service_traffic() {
    let r = rules(None);
    for expected in [
        ":KUBE-MARK-MASQ - [0:0]",
        ":KUBE-POSTROUTING - [0:0]",
        "-A KUBE-POSTROUTING -m comment --comment \"kubernetes service traffic requiring SNAT\" -j MASQUERADE",
    ] {
        assert!(r.contains(expected), "missing {expected:?} in\n{r}");
    }
}
