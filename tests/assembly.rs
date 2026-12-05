use aios_kernel::{AssemblyError, Catalog, Manifest, Service, ServiceConsumer, ServiceId};

struct Store;
impl Service for Store {
    const ID: ServiceId = ServiceId {
        name: "test.store",
        major: 1,
    };
    type Api = String;
}

struct NameCollision;
impl Service for NameCollision {
    const ID: ServiceId = Store::ID;
    type Api = String;
}

struct Index;
impl Service for Index {
    const ID: ServiceId = ServiceId {
        name: "test.index",
        major: 1,
    };
    type Api = usize;
}

fn catalog(manifests: impl IntoIterator<Item = Manifest>) -> Catalog {
    let mut catalog = Catalog::new();
    for manifest in manifests {
        catalog.register(manifest).unwrap();
    }
    catalog
}

#[test]
fn plan_orders_transitive_dependencies_independently_of_selection_order() {
    let catalog = catalog([
        Manifest::new("consumer").requires::<Index>(0),
        Manifest::new("index")
            .requires::<Store>(1)
            .provides::<Index>(0),
        Manifest::new("store").provides::<Store>(2),
    ]);
    for selected in [
        ["consumer", "store", "index"],
        ["index", "consumer", "store"],
    ] {
        let plan = catalog.plan(&selected).unwrap();
        assert_eq!(plan.startup_order(), &["store", "index", "consumer"]);
        let bindings: Vec<_> = plan.bindings().collect();
        assert_eq!(bindings[0].service, Index::ID);
        assert_eq!(bindings[0].provider, "index");
        assert_eq!(
            bindings[0].consumers,
            [ServiceConsumer {
                component: "consumer",
                required_minor: 0
            }]
        );
        assert_eq!(bindings[1].service, Store::ID);
        assert_eq!(bindings[1].provider, "store");
        assert_eq!(bindings[1].offered_minor, 2);
        assert_eq!(
            bindings[1].consumers,
            [ServiceConsumer {
                component: "index",
                required_minor: 1
            }]
        );
    }
}

#[test]
fn plan_reports_missing_and_incompatible_dependencies() {
    let catalog = catalog([
        Manifest::new("consumer").requires::<Store>(1),
        Manifest::new("old").provides::<Store>(0),
    ]);

    assert_eq!(
        catalog.plan(&["consumer"]).unwrap_err(),
        AssemblyError::MissingService {
            component: "consumer",
            service: Store::ID,
        }
    );
    assert_eq!(
        catalog.plan(&["consumer", "old"]).unwrap_err(),
        AssemblyError::VersionMismatch {
            component: "consumer",
            provider: "old",
            service: Store::ID,
            required_minor: 1,
            offered_minor: 0,
        }
    );
}

#[test]
fn a_service_identity_keeps_one_rust_contract_across_the_catalog() {
    struct OtherIndex;
    impl Service for OtherIndex {
        const ID: ServiceId = Index::ID;
        type Api = String;
    }

    let mut catalog = catalog([Manifest::new("consumer").requires::<Store>(1)]);
    assert_eq!(
        catalog.register(
            Manifest::new("colliding")
                .provides::<Index>(0)
                .provides::<NameCollision>(1)
        ),
        Err(AssemblyError::ServiceContractMismatch {
            component: "colliding",
            registered_by: "consumer",
            service: Store::ID,
        })
    );
    assert!(catalog.manifest("colliding").is_none());
    catalog
        .register(Manifest::new("another").provides::<OtherIndex>(0))
        .unwrap();
    assert_eq!(catalog.manifests().len(), 2);
}

#[test]
fn plan_requires_an_explicit_provider_choice() {
    let catalog = catalog([
        Manifest::new("store-a").provides::<Store>(1),
        Manifest::new("store-b").provides::<Store>(1),
    ]);
    assert_eq!(
        catalog.plan(&["store-b", "store-a"]).unwrap_err(),
        AssemblyError::ConflictingProviders {
            service: Store::ID,
            first: "store-a",
            second: "store-b",
        }
    );
}

#[test]
fn plan_rejects_two_components_claiming_one_exclusive_resource() {
    let catalog = catalog([
        Manifest::new("driver-a").reserves_exclusively("device.capture"),
        Manifest::new("driver-b").reserves_exclusively("device.capture"),
    ]);
    assert_eq!(
        catalog.plan(&["driver-b", "driver-a"]).unwrap_err(),
        AssemblyError::ConflictingExclusiveResource {
            resource: "device.capture",
            first: "driver-a",
            second: "driver-b",
        }
    );
    assert!(catalog.plan(&["driver-b"]).is_ok());
}

#[test]
fn plan_reports_a_real_cycle_without_indirect_dependents() {
    let catalog = catalog([
        Manifest::new("a-consumer").requires::<Index>(0),
        Manifest::new("index")
            .requires::<Store>(0)
            .provides::<Index>(0),
        Manifest::new("store")
            .requires::<Index>(0)
            .provides::<Store>(0),
    ]);
    assert_eq!(
        catalog.plan(&["store", "a-consumer", "index"]).unwrap_err(),
        AssemblyError::DependencyCycle(vec!["index", "store", "index"])
    );
}
