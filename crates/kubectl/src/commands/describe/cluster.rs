//! `kubectl describe` for CertificateSigningRequest, ServiceCIDR, IPAddress
//! and VolumeAttributesClass.
//!
//! Ports, from `staging/src/k8s.io/kubectl/pkg/describe/describe.go`:
//! `describeServiceCIDRV1` (:2796), `describeIPAddressV1` (:2884),
//! `describeCertificateSigningRequest` (:3735), `extractCSRStatus` and
//! `describeVolumeAttributesClass` (:4562); and `ParseCSR`
//! (`pkg/util/certificate/certificate.go`). The `v1beta1` variants print the
//! same fields.

use anyhow::{anyhow, Result};
use chrono::{DateTime, Duration, Utc};
use kubernetes_rs_common::go_pem;
use kubernetes_rs_common::go_url::GoUrl;
use kubernetes_rs_common::go_x509_csr::parse_certificate_request;
use kubernetes_rs_common::resources::Event;
use serde_json::Value;
use std::collections::BTreeMap;

use super::controllers::rfc1123z_at;
use super::events::{
    describe_events_at, human_duration, print_annotations_multiline, print_labels_multiline,
    PrefixWriter, LEVEL_0, LEVEL_1,
};

fn str_at<'a>(obj: &'a Value, ptr: &str) -> &'a str {
    obj.pointer(ptr).and_then(Value::as_str).unwrap_or("")
}

fn string_map(obj: &Value, ptr: &str) -> BTreeMap<String, String> {
    obj.pointer(ptr)
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                .collect()
        })
        .unwrap_or_default()
}

/// `labels.FormatLabels`.
fn format_labels(m: &BTreeMap<String, String>) -> String {
    if m.is_empty() {
        return "<none>".to_string();
    }
    m.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn finish(mut w: PrefixWriter, events: Option<&[Event]>, now: DateTime<Utc>) -> String {
    if let Some(events) = events {
        describe_events_at(events, &mut w, now);
    }
    w.finish()
}

/// `Name`, `Labels`, `Annotations`.
fn head(obj: &Value) -> PrefixWriter {
    let mut w = PrefixWriter::new();
    let name = str_at(obj, "/metadata/name");
    w.write(LEVEL_0, &format!("Name:\t{name}\n"));
    print_labels_multiline(&mut w, "Labels", &string_map(obj, "/metadata/labels"));
    print_annotations_multiline(
        &mut w,
        "Annotations",
        &string_map(obj, "/metadata/annotations"),
    );
    w
}

/// `describeServiceCIDRV1`.
pub fn describe_service_cidr(obj: &Value, events: Option<&[Event]>, now: DateTime<Utc>) -> String {
    let mut w = head(obj);
    let cidrs: Vec<&str> = obj
        .pointer("/spec/cidrs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    w.write(LEVEL_0, &format!("CIDRs:\t{}\n", cidrs.join(", ")));
    let conditions = obj
        .pointer("/status/conditions")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    if !conditions.is_empty() {
        w.write(LEVEL_0, "Status:\n");
        w.write(LEVEL_0, "Conditions:\n");
        w.write(
            LEVEL_1,
            "Type\tStatus\tLastTransitionTime\tReason\tMessage\n",
        );
        w.write(
            LEVEL_1,
            "----\t------\t------------------\t------\t-------\n",
        );
        for c in conditions {
            w.write(
                LEVEL_1,
                &format!(
                    "{}\t{}\t{}\t{}\t{}\n",
                    str_at(c, "/type"),
                    str_at(c, "/status"),
                    rfc1123z_at(c, "/lastTransitionTime"),
                    str_at(c, "/reason"),
                    str_at(c, "/message")
                ),
            );
        }
    }
    finish(w, events, now)
}

/// `describeIPAddressV1`.
pub fn describe_ip_address(obj: &Value, events: Option<&[Event]>, now: DateTime<Utc>) -> String {
    let mut w = head(obj);
    if let Some(parent) = obj.pointer("/spec/parentRef").filter(|p| !p.is_null()) {
        w.write(LEVEL_0, "Parent Reference:\n");
        for (label, ptr) in [
            ("Group", "/group"),
            ("Resource", "/resource"),
            ("Namespace", "/namespace"),
            ("Name", "/name"),
        ] {
            w.write(LEVEL_1, &format!("{label}:\t{}\n", str_at(parent, ptr)));
        }
    }
    finish(w, events, now)
}

/// `describeVolumeAttributesClass`.
pub fn describe_volume_attributes_class(
    vac: &Value,
    events: Option<&[Event]>,
    now: DateTime<Utc>,
) -> String {
    let mut w = PrefixWriter::new();
    let name = str_at(vac, "/metadata/name");
    w.write(LEVEL_0, &format!("Name:\t{name}\n"));
    let annotations = format_labels(&string_map(vac, "/metadata/annotations"));
    w.write(LEVEL_0, &format!("Annotations:\t{annotations}\n"));
    let driver = str_at(vac, "/driverName");
    w.write(LEVEL_0, &format!("DriverName:\t{driver}\n"));
    let parameters = format_labels(&string_map(vac, "/parameters"));
    w.write(LEVEL_0, &format!("Parameters:\t{parameters}\n"));
    finish(w, events, now)
}

/// `extractCSRStatus`.
fn csr_status(csr: &Value) -> String {
    let has = |kind: &str| {
        csr.pointer("/status/conditions")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .any(|c| str_at(c, "/type") == kind)
    };
    let mut status = if has("Denied") {
        "Denied"
    } else if has("Approved") {
        "Approved"
    } else {
        "Pending"
    }
    .to_string();
    if has("Failed") {
        status.push_str(",Failed");
    }
    if !str_at(csr, "/status/certificate").is_empty() {
        status.push_str(",Issued");
    }
    status
}

/// The `printListHelper` of `describeCertificateSigningRequest`.
fn print_list(w: &mut PrefixWriter, name: &str, values: &[String]) {
    if values.is_empty() {
        return;
    }
    w.write(LEVEL_0, &format!("\t{name}:\t"));
    w.write(LEVEL_0, &values.join("\n\t\t"));
    w.write(LEVEL_0, "\n");
}

/// `describeCertificateSigningRequest`, after `ParseCSR`.
pub fn describe_certificate_signing_request(
    csr: &Value,
    events: Option<&[Event]>,
    now: DateTime<Utc>,
) -> Result<String> {
    use base64::Engine;
    let parse_error = |e: String| anyhow!("Error parsing CSR: {e}");
    let request = base64::engine::general_purpose::STANDARD
        .decode(str_at(csr, "/spec/request"))
        .map_err(|e| parse_error(e.to_string()))?;
    let block = go_pem::decode(&request)
        .map(|(block, _)| block)
        .filter(|b| b.kind == "CERTIFICATE REQUEST")
        .ok_or_else(|| parse_error("PEM block type must be CERTIFICATE REQUEST".into()))?;
    let request = parse_certificate_request(&block.der).map_err(parse_error)?;
    let subject = &request.subject;

    let mut w = PrefixWriter::new();
    let name = str_at(csr, "/metadata/name");
    w.write(LEVEL_0, &format!("Name:\t{name}\n"));
    let labels = format_labels(&string_map(csr, "/metadata/labels"));
    w.write(LEVEL_0, &format!("Labels:\t{labels}\n"));
    let annotations = format_labels(&string_map(csr, "/metadata/annotations"));
    w.write(LEVEL_0, &format!("Annotations:\t{annotations}\n"));
    let created = rfc1123z_at(csr, "/metadata/creationTimestamp");
    w.write(LEVEL_0, &format!("CreationTimestamp:\t{created}\n"));
    let user = str_at(csr, "/spec/username");
    w.write(LEVEL_0, &format!("Requesting User:\t{user}\n"));
    let signer = str_at(csr, "/spec/signerName");
    if !signer.is_empty() {
        w.write(LEVEL_0, &format!("Signer:\t{signer}\n"));
    }
    if let Some(secs) = csr
        .pointer("/spec/expirationSeconds")
        .and_then(Value::as_i64)
    {
        let d = human_duration(Duration::seconds(secs));
        w.write(LEVEL_0, &format!("Requested Duration:\t{d}\n"));
    }
    w.write(LEVEL_0, &format!("Status:\t{}\n", csr_status(csr)));

    w.write(LEVEL_0, "Subject:\n");
    w.write(
        LEVEL_0,
        &format!("\tCommon Name:\t{}\n", subject.common_name),
    );
    w.write(
        LEVEL_0,
        &format!("\tSerial Number:\t{}\n", subject.serial_number),
    );
    for (label, values) in [
        ("Organization", &subject.organization),
        ("Organizational Unit", &subject.organizational_unit),
        ("Country", &subject.country),
        ("Locality", &subject.locality),
        ("Province", &subject.province),
        ("StreetAddress", &subject.street_address),
        ("PostalCode", &subject.postal_code),
    ] {
        print_list(&mut w, label, values);
    }

    let names = &request.names;
    let uris: Vec<String> = names.uris.iter().map(GoUrl::to_go_string).collect();
    // `net.IP.String()` prints an IPv4-mapped address as IPv4.
    let ips: Vec<String> = names
        .ip_addresses
        .iter()
        .map(|ip| ip.to_canonical().to_string())
        .collect();
    if names.dns_names.len() + names.email_addresses.len() + ips.len() + uris.len() > 0 {
        w.write(LEVEL_0, "Subject Alternative Names:\n");
        print_list(&mut w, "DNS Names", &names.dns_names);
        print_list(&mut w, "Email Addresses", &names.email_addresses);
        print_list(&mut w, "URIs", &uris);
        print_list(&mut w, "IP Addresses", &ips);
    }
    Ok(finish(w, events, now))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use serde_json::json;

    fn squeeze(s: &str) -> String {
        s.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn certificate_signing_request_prints_subject_and_sans() {
        let mut params =
            rcgen::CertificateParams::new(vec!["a.example".into(), "10.0.0.1".into()]).unwrap();
        let mut dn = rcgen::DistinguishedName::new();
        dn.push(rcgen::DnType::CommonName, "system:node:n1");
        dn.push(rcgen::DnType::OrganizationName, "system:nodes");
        params.distinguished_name = dn;
        let key = rcgen::KeyPair::generate().unwrap();
        let pem = params.serialize_request(&key).unwrap().pem().unwrap();
        let csr = json!({
            "metadata": {"name": "csr-1"},
            "spec": {
                "request": base64::engine::general_purpose::STANDARD.encode(pem),
                "username": "admin", "signerName": "kubernetes.io/kubelet-serving",
                "expirationSeconds": 3600
            },
            "status": {"conditions": [{"type": "Approved"}], "certificate": "eA=="}
        });
        let out = squeeze(&describe_certificate_signing_request(&csr, None, Utc::now()).unwrap());
        for line in [
            "Requested Duration: 60m",
            "Status: Approved,Issued",
            "Common Name: system:node:n1",
            "Organization: system:nodes",
            "DNS Names: a.example",
            "IP Addresses: 10.0.0.1",
        ] {
            assert!(out.contains(line), "{line:?} in {out}");
        }
    }

    /// `ParseCertificateRequest` rejects bytes after the request.
    #[test]
    fn trailing_data_after_the_request_is_an_error() {
        let params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        let key = rcgen::KeyPair::generate().unwrap();
        let pem = params.serialize_request(&key).unwrap().pem().unwrap();
        let mut der = go_pem::decode(pem.as_bytes()).unwrap().0.der;
        der.push(0);
        let der = base64::engine::general_purpose::STANDARD.encode(der);
        let pem = format!(
            "-----BEGIN CERTIFICATE REQUEST-----\n{der}\n-----END CERTIFICATE REQUEST-----\n"
        );
        let request = base64::engine::general_purpose::STANDARD.encode(pem);
        let csr = json!({"spec": {"request": request}});
        let err = describe_certificate_signing_request(&csr, None, Utc::now()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Error parsing CSR: asn1: syntax error: trailing data"
        );
    }

    #[test]
    fn a_request_that_is_not_a_csr_is_an_error() {
        let csr = json!({"spec": {"request": "eA=="}});
        let err = describe_certificate_signing_request(&csr, None, Utc::now()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Error parsing CSR: PEM block type must be CERTIFICATE REQUEST"
        );
    }

    /// `TestDescribeServiceCIDR`, `TestDescribeIPAddress` and
    /// `TestDescribeVolumeAttributesClass` (describe_test.go).
    #[test]
    fn upstream_outputs() {
        let cidr = json!({
            "metadata": {"name": "foo.123"},
            "spec": {"cidrs": ["10.1.0.0/16", "fd00:1:1::/64"]}
        });
        assert_eq!(
            describe_service_cidr(&cidr, Some(&[]), Utc::now()),
            "Name:         foo.123
Labels:       <none>
Annotations:  <none>
CIDRs:        10.1.0.0/16, fd00:1:1::/64
Events:       <none>
"
        );
        let ip = json!({
            "metadata": {"name": "foo.123"},
            "spec": {"parentRef": {
                "group": "mygroup", "resource": "myresource",
                "namespace": "mynamespace", "name": "myname"
            }}
        });
        assert_eq!(
            describe_ip_address(&ip, Some(&[]), Utc::now()),
            "Name:         foo.123
Labels:       <none>
Annotations:  <none>
Parent Reference:
  Group:      mygroup
  Resource:   myresource
  Namespace:  mynamespace
  Name:       myname
Events:       <none>
"
        );
        let vac = json!({
            "metadata": {"name": "foo", "annotations": {"name": "bar"}},
            "driverName": "my-driver",
            "parameters": {"param1": "value1", "param2": "value2"}
        });
        assert_eq!(
            describe_volume_attributes_class(&vac, Some(&[]), Utc::now()),
            "Name:         foo
Annotations:  name=bar
DriverName:   my-driver
Parameters:   param1=value1,param2=value2
Events:       <none>
"
        );
    }

    #[test]
    fn network_and_storage_objects() {
        let ip = json!({"metadata": {"name": "10.0.0.1"}, "spec": {"parentRef": {"resource": "services", "name": "kubernetes"}}});
        let out = squeeze(&describe_ip_address(&ip, None, Utc::now()));
        assert!(
            out.contains("Parent Reference: Group: Resource: services"),
            "{out}"
        );
        let cidr = json!({"metadata": {"name": "kubernetes"}, "spec": {"cidrs": ["10.96.0.0/12", "fd00::/108"]}});
        let out = squeeze(&describe_service_cidr(&cidr, None, Utc::now()));
        assert!(out.contains("CIDRs: 10.96.0.0/12, fd00::/108"), "{out}");
        let vac = json!({"metadata": {"name": "gold"}, "driverName": "d.csi", "parameters": {"iops": "1"}});
        let out = squeeze(&describe_volume_attributes_class(&vac, None, Utc::now()));
        assert!(
            out.contains("Annotations: <none> DriverName: d.csi Parameters: iops=1"),
            "{out}"
        );
    }
}
