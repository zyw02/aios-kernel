use aios_kernel::{AssemblyError, Catalog, Manifest, Service, ServiceId};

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
    }
}

#[test]
fn plan_reports_missing_and_incompatible_dependencies() {
    let catalog = catalog([
        Manifest::new("consumer").requires::<Store>(1),
        Manifest::new("old").provides::<Store>(0),
        Manifest::new("collision").provides::<NameCollision>(1),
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
    assert_eq!(
        catalog.plan(&["consumer", "collision"]).unwrap_err(),
        AssemblyError::InterfaceMismatch {
            component: "consumer",
            provider: "collision",
            service: Store::ID,
        }
    );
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
