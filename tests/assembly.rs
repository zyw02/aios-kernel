use aios_kernel::{
    AssemblyError, Catalog, ComponentSelection, Manifest, Service, ServiceConsumer, ServiceId,
    ServiceKey, ServiceReference,
};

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
fn borrowed_route_names_are_checked_against_registered_contracts() {
    let catalog = catalog([
        Manifest::new("consumer")
            .requires_named::<Store>("slot", 1)
            .uses_group::<Store>("group", 1),
        Manifest::new("other").provides_named::<Index>("export", 1),
        Manifest::new("store").provides_named::<Store>("existing", 1),
    ]);
    let reference = ServiceReference {
        interface: Store::ID.name,
        major: 1,
        name: Some("slot"),
    };
    let choice = ComponentSelection::new("consumer");
    assert!(matches!(
        choice.clone().bind_dependency_by_name(
            &catalog,
            ServiceReference {
                major: 2,
                ..reference
            },
            Some("existing"),
        ),
        Err(AssemblyError::UnknownImportAddress {
            component: "consumer",
            major: 2,
            ..
        })
    ));
    assert!(matches!(
        choice.clone().bind_dependency_by_name(&catalog, reference, Some("export")),
        Err(AssemblyError::UnknownExportAddress { service: Store::ID, name }) if name == "export"
    ));
    assert!(matches!(
        choice.bind_group_by_name(&catalog, reference, &[Some("existing")]),
        Err(AssemblyError::DependencyKindConflict { component: "consumer", key })
            if key == ServiceKey::named(Store::ID, "slot")
    ));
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
                required_minor: 0,
                required: true,
            }]
        );
        assert_eq!(bindings[1].service, Store::ID);
        assert_eq!(bindings[1].provider, "store");
        assert_eq!(bindings[1].offered_minor, 2);
        assert_eq!(
            bindings[1].consumers,
            [ServiceConsumer {
                component: "index",
                required_minor: 1,
                required: true,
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
                .provides_named::<NameCollision>("archive", 1)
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
fn named_service_requirements_resolve_each_provider_and_version_separately() {
    let catalog = catalog([
        Manifest::new("active-store").provides_named::<Store>("active", 1),
        Manifest::new("archive-store").provides_named::<Store>("archive", 2),
        Manifest::new("old-archive").provides_named::<Store>("archive", 0),
        Manifest::new("default-store").provides::<Store>(2),
        Manifest::new("reader")
            .requires_named::<Store>("active", 1)
            .requires_named::<Store>("archive", 1),
    ]);
    let plan = catalog
        .plan(&["reader", "archive-store", "active-store"])
        .unwrap();
    assert_eq!(
        plan.startup_order(),
        ["active-store", "archive-store", "reader"]
    );
    let bindings: Vec<_> = plan
        .bindings()
        .map(|binding| (binding.key(), binding.provider))
        .collect();
    assert_eq!(
        bindings,
        [
            (ServiceKey::named(Store::ID, "active"), "active-store"),
            (ServiceKey::named(Store::ID, "archive"), "archive-store"),
        ]
    );
    assert_eq!(
        catalog
            .plan(&["reader", "active-store", "default-store"])
            .unwrap_err(),
        AssemblyError::NamedService {
            name: "archive",
            error: Box::new(AssemblyError::MissingService {
                component: "reader",
                service: Store::ID
            }),
        }
    );
    assert_eq!(
        catalog
            .plan(&["reader", "active-store", "old-archive"])
            .unwrap_err(),
        AssemblyError::NamedService {
            name: "archive",
            error: Box::new(AssemblyError::VersionMismatch {
                component: "reader",
                provider: "old-archive",
                service: Store::ID,
                required_minor: 1,
                offered_minor: 0,
            }),
        }
    );
    assert_eq!(
        catalog.plan(&["archive-store", "old-archive"]).unwrap_err(),
        AssemblyError::NamedService {
            name: "archive",
            error: Box::new(AssemblyError::ConflictingProviders {
                service: Store::ID,
                first: "archive-store",
                second: "old-archive",
            }),
        }
    );
}

#[test]
fn optional_imports_allow_absence_and_check_selected_provider_versions() {
    let catalog = catalog([
        Manifest::new("reader").uses_optional_named::<Store>("history", 1),
        Manifest::new("history").provides_named::<Store>("history", 1),
        Manifest::new("old-history").provides_named::<Store>("history", 0),
    ]);
    let standalone = catalog.plan(&["reader"]).unwrap();
    assert_eq!(standalone.startup_order(), ["reader"]);
    assert_eq!(standalone.bindings().len(), 0);

    let connected = catalog.plan(&["reader", "history"]).unwrap();
    assert_eq!(connected.startup_order(), ["history", "reader"]);
    assert_eq!(
        connected.bindings().next().unwrap().consumers,
        [ServiceConsumer {
            component: "reader",
            required_minor: 1,
            required: false
        }]
    );
    assert!(matches!(
        catalog.plan(&["reader", "old-history"]),
        Err(AssemblyError::NamedService { name: "history", error })
            if matches!(*error, AssemblyError::VersionMismatch { .. })
    ));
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
