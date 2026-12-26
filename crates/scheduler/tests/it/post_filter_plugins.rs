//! PostFilter plugin objects registered out of tree
//! (`WithFrameworkOutOfTreeRegistry`), run by `RunPostFilterPlugins`
//! (runtime/framework.go:1080-1125).

use async_trait::async_trait;
use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_scheduler::diagnosis::Diagnosis;
use kubernetes_rs_scheduler::framework_runtime::{ExtensionPoint, PluginInstance, Registry};
use kubernetes_rs_scheduler::fwk::{Code, CycleState, Handle, Plugin, PostFilterPlugin, Status};
use kubernetes_rs_scheduler::queue::{
    priority_sort_less, NominatingInfo, PriorityQueue, PriorityQueueOptions,
};
use kubernetes_rs_scheduler::scheduler::{PostFilterOutcome, Scheduler};
use kubernetes_rs_scheduler::scheduler_config::profiles_from_config_with_registry;
use kubernetes_rs_storage::{memory::MemoryStorage, Storage};
use serde_json::json;
use std::sync::{Arc, Mutex};

const INJECTED: &str = "injected status";

/// `TestPlugin` (framework_test.go) at PostFilter: records that it ran and
/// returns the injected code, with `nominate` as its `PostFilterResult`.
#[derive(Clone)]
struct Injected {
    name: &'static str,
    code: Code,
    nominate: Option<&'static str>,
    ran: Arc<Mutex<Vec<String>>>,
}

impl Plugin for Injected {
    fn name(&self) -> &'static str {
        self.name
    }
}

#[async_trait]
impl PostFilterPlugin for Injected {
    async fn post_filter(
        &self,
        _state: &CycleState,
        _pod: &Pod,
        node_to_status: &Diagnosis,
        _handle: &dyn Handle,
    ) -> (Option<NominatingInfo>, Status) {
        // The plugin reads the Filter verdicts (`NodeToStatusReader`).
        self.ran.lock().unwrap().push(format!(
            "{}:{:?}",
            self.name,
            node_to_status.node_code("n1")
        ));
        (
            self.nominate.map(NominatingInfo::override_node),
            Status::new(self.code, vec![INJECTED.to_string()]),
        )
    }
}

fn scheduler(storage: Arc<MemoryStorage>, plugins: &[Injected]) -> Scheduler<MemoryStorage> {
    let mut r = Registry::in_tree();
    for pl in plugins {
        let pl = pl.clone();
        r.register_factory(
            pl.name,
            &[ExtensionPoint::PostFilter],
            Arc::new(move |_, _| {
                Ok(PluginInstance {
                    post_filter: Some(Arc::new(pl.clone())),
                    ..Default::default()
                })
            }),
        )
        .unwrap();
    }
    let enabled: Vec<_> = plugins.iter().map(|p| json!({"name": p.name})).collect();
    let config = json!({"profiles": [{
        "schedulerName": "default-scheduler",
        "plugins": {
            "multiPoint": {"disabled": [{"name": "*"}]},
            "queueSort": {"enabled": [{"name": "PrioritySort"}]},
            "filter": {"enabled": [{"name": "NodeUnschedulable"}]},
            "bind": {"enabled": [{"name": "DefaultBinder"}]},
            "postFilter": {"enabled": enabled},
        },
    }]});
    let profiles = profiles_from_config_with_registry(&config.to_string(), false, &r).unwrap();
    Scheduler::new_with_profiles(storage, 1, profiles)
}

fn pod() -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "u"},
        "spec": {"containers": [{"name": "c", "image": "i"}]}
    }))
    .unwrap()
}

/// The cases of `TestPostFilterPlugins` (framework_test.go:2159-2259), plus
/// the `PostFilterResult` kept along the way (framework.go:1086-1124).
#[tokio::test]
async fn post_filter_plugins_run_until_a_final_status() {
    use Code::{Error, Success, Unschedulable, UnschedulableAndUnresolvable};
    let nominate = |n: &str| PostFilterOutcome::Nominate(n.to_string());
    let wait = || PostFilterOutcome::Wait;
    type Spec = (Code, Option<&'static str>);
    let cases: Vec<(&str, Vec<Spec>, usize, PostFilterOutcome, usize)> = vec![
        ("single success", vec![(Success, None)], 1, wait(), 1),
        (
            "unschedulable, then success",
            vec![(Unschedulable, None), (Success, Some("n2"))],
            2,
            nominate("n2"),
            1,
        ),
        (
            "success ends the chain",
            vec![(Success, Some("n1")), (Unschedulable, None)],
            1,
            nominate("n1"),
            1,
        ),
        (
            "error ends the chain and drops the result",
            vec![(Unschedulable, Some("n1")), (Error, None), (Success, None)],
            2,
            wait(),
            1,
        ),
        (
            "unresolvable ends the chain with its own result",
            vec![
                (Unschedulable, Some("n1")),
                (UnschedulableAndUnresolvable, None),
                (Success, None),
            ],
            2,
            wait(),
            1,
        ),
        (
            "both unschedulable keep the last result that is not a noop",
            vec![(Unschedulable, Some("n1")), (Unschedulable, None)],
            2,
            nominate("n1"),
            2,
        ),
        (
            "an empty nominated node clears the nomination",
            vec![(Unschedulable, Some(""))],
            1,
            PostFilterOutcome::ClearNomination,
            1,
        ),
    ];
    const NAMES: [&str; 3] = ["TestPlugin1", "TestPlugin2", "TestPlugin3"];
    for (case, specs, ran_want, outcome_want, reasons) in cases {
        let ran = Arc::new(Mutex::new(Vec::new()));
        let plugins: Vec<Injected> = specs
            .iter()
            .zip(NAMES)
            .map(|((code, nominate), name)| Injected {
                name,
                code: *code,
                nominate: *nominate,
                ran: ran.clone(),
            })
            .collect();
        let mut diagnosis = Diagnosis::default();
        diagnosis.set_node_code("n1", Unschedulable);
        let (outcome, msg) = scheduler(Arc::new(MemoryStorage::new()), &plugins)
            .post_filter_with_state(
                Some(&CycleState::new()),
                &pod(),
                &[],
                &[],
                &Default::default(),
                &[],
                &diagnosis,
            )
            .await;
        let want_ran: Vec<String> = NAMES[..ran_want]
            .iter()
            .map(|n| format!("{n}:Unschedulable"))
            .collect();
        assert_eq!(*ran.lock().unwrap(), want_ran, "{case}");
        assert_eq!(
            format!("{outcome:?}"),
            format!("{outcome_want:?}"),
            "{case}"
        );
        assert_eq!(msg, vec![INJECTED; reasons].join(", "), "{case}");
    }
}

/// The nominated node of an out-of-tree `PostFilterResult` reaches the pod's
/// status (`handleSchedulingFailure`, schedule_one.go:1069-1090).
#[tokio::test]
async fn scheduling_cycle_records_the_nominated_node() {
    let storage = Arc::new(MemoryStorage::new());
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n1"},
        "spec": {"unschedulable": true}
    }))
    .unwrap();
    storage.create("/registry/nodes/n1", &node).await.unwrap();
    storage
        .create("/registry/pods/default/p", &pod())
        .await
        .unwrap();
    let s = scheduler(
        storage.clone(),
        &[Injected {
            name: "TestPlugin1",
            code: Code::Success,
            nominate: Some("n1"),
            ran: Default::default(),
        }],
    );
    let queue = PriorityQueue::new(priority_sort_less(), PriorityQueueOptions::default());
    s.try_schedule_pod(&queue, "pods/default/p").await.unwrap();
    let got: Pod = storage.get("/registry/pods/default/p").await.unwrap();
    assert_eq!(
        got.status.and_then(|s| s.nominated_node_name).as_deref(),
        Some("n1")
    );
}
