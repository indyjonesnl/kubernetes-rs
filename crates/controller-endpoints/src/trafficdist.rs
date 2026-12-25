//! Port of `staging/src/k8s.io/endpointslice/trafficdist/trafficdist.go`: the
//! hints of the Service `trafficDistribution` field.

use kubernetes_rs_common::resources::endpointslice::{Endpoint, EndpointHints, ForNode, ForZone};
use kubernetes_rs_common::resources::EndpointSlice;

/// `PreferClose`, `PreferSameZone` and `PreferSameNode`
/// (`closeTrafficDistribution`). `ServiceTrafficDistribution` and
/// `PreferSameTrafficDistribution` are GA and locked on in 1.35.
pub fn is_close(traffic_distribution: &str) -> bool {
    matches!(
        traffic_distribution,
        "PreferClose" | "PreferSameZone" | "PreferSameNode"
    )
}

/// `heuristic`: `defaultHeuristic` when `None`, else `preferCloseHeuristic`
/// with `generateNodeHints`.
#[derive(Clone, Copy)]
struct Heuristic(Option<bool>);

fn ready(endpoint: &Endpoint) -> bool {
    endpoint.conditions.as_ref().and_then(|c| c.ready) == Some(true)
}

/// The names in a hint list, `[]` when there is none.
fn zones(hints: Option<&EndpointHints>) -> Vec<&str> {
    let zones = hints.and_then(|h| h.for_zones.as_deref());
    zones
        .unwrap_or_default()
        .iter()
        .map(|z| z.name.as_str())
        .collect()
}

fn nodes(hints: Option<&EndpointHints>) -> Vec<&str> {
    let nodes = hints.and_then(|h| h.for_nodes.as_deref());
    nodes
        .unwrap_or_default()
        .iter()
        .map(|n| n.name.as_str())
        .collect()
}

impl Heuristic {
    fn needs_update(self, slice: &EndpointSlice) -> bool {
        let Some(node_hints) = self.0 else {
            return slice.endpoints.iter().any(|e| e.hints.is_some());
        };
        slice.endpoints.iter().filter(|e| ready(e)).any(|e| {
            let want_zones: Vec<&str> = e.zone.as_deref().into_iter().collect();
            let want_nodes: Vec<&str> = e
                .node_name
                .as_deref()
                .filter(|_| node_hints)
                .into_iter()
                .collect();
            zones(e.hints.as_ref()) != want_zones || nodes(e.hints.as_ref()) != want_nodes
        })
    }

    fn update(self, slice: &mut EndpointSlice) {
        let Some(node_hints) = self.0 else {
            slice.endpoints.iter_mut().for_each(|e| e.hints = None);
            return;
        };
        for e in slice.endpoints.iter_mut().filter(|e| ready(e)) {
            let for_zones = e.zone.clone().map(|name| vec![ForZone { name }]);
            let for_nodes = e
                .node_name
                .clone()
                .filter(|_| node_hints)
                .map(|name| vec![ForNode { name }]);
            e.hints = (for_zones.is_some() || for_nodes.is_some()).then_some(EndpointHints {
                for_zones,
                for_nodes,
            });
        }
    }
}

/// `ReconcileHints`: unchanged slices with missing or wrong hints move to the
/// update list, then every slice to create or update gets its hints.
pub fn reconcile_hints(
    traffic_distribution: Option<&str>,
    to_create: &mut [EndpointSlice],
    to_update: &mut Vec<EndpointSlice>,
    unchanged: Vec<EndpointSlice>,
) {
    let heuristic = Heuristic(
        traffic_distribution
            .filter(|t| is_close(t))
            .map(|t| t == "PreferSameNode"),
    );
    to_update.extend(
        unchanged
            .into_iter()
            .filter(|slice| heuristic.needs_update(slice)),
    );
    for slice in to_create.iter_mut().chain(to_update.iter_mut()) {
        heuristic.update(slice);
    }
}
