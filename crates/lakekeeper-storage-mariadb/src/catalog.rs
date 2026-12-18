use std::collections::{HashMap, HashSet};

use chrono::Duration;
use iceberg::{NamespaceIdent, spec::ViewMetadata};
use iceberg_ext::catalog::rest::ErrorModel;
use lakekeeper::{
    SecretId,
    api::{
        endpoints::EndpointFlat,
        iceberg::v1::{
            PaginatedMapping, PaginationQuery, namespace::NamespaceDropFlags,
            tables::LoadTableFilters,
        },
        management::v1::{
            DeleteWarehouseQuery, TabularType,
            project::{EndpointStatisticsResponse, TimeWindowSelector, WarehouseFilter},
            role::UpdateRoleSourceSystemRequest,
            task_queue::{GetTaskQueueConfigResponse, SetTaskQueueConfigRequest},
            tasks::ListTasksRequest,
            user::{ListUsersResponse, SearchUserResponse, UserLastUpdatedWith, UserType},
            warehouse::{TabularDeleteProfile, WarehouseStatisticsResponse},
        },
    },
    service::{
        AddRoleMembersError, AddRoleMembersResult, AddUserRoleAssignmentsError,
        AddUserRoleAssignmentsResult, ApplyGrantsStoreError, ApplyTagError, ArcProjectId,
        AssignedRole, CatalogBackendError, CatalogCreateNamespaceError, CatalogCreateRoleRequest,
        CatalogCreateTagDefinitionRequest, CatalogCreateWarehouseError,
        CatalogCreateWarehouseRequest, CatalogDeleteWarehouseError, CatalogGetNamespaceError,
        CatalogGetWarehouseByIdError, CatalogGetWarehouseByNameError, CatalogListNamespaceError,
        CatalogListNamespacesResponse, CatalogListRolesByIdFilter, CatalogListWarehousesError,
        CatalogMoveNamespaceError, CatalogNamespaceDropError, CatalogRenameWarehouseError,
        CatalogRoleForAssignment, CatalogSearchTabularResponse, CatalogSetNamespaceProtectedError,
        CatalogStore, CatalogUpdateNamespacePropertiesError, CatalogUserRoleAssignmentUser,
        CatalogView, ClearTabularDeletedAtError, CommitTableTransactionError, CommitViewError,
        CreateGenericTableError, CreateNamespaceRequest, CreateOrUpdateUserResponse,
        CreateRoleError, CreateTableError, CreateTagDefinitionError, CreateViewError,
        DeleteRoleError, DeleteTagDefinitionError, DeletedUser, DeletedWarehouse,
        DropGenericTableError, DropTabularError, EffectiveTagCandidate,
        EnsureWarehouseSpecMutableError, GenericTableCreation, GenericTableId, GenericTableInfo,
        GenericTableListEntry, GetProjectResponse, GetTabularInfoByLocationError,
        GetTabularInfoError, GetTaskDetailsError, ListCatalogRoleMembersPage,
        ListGenericTablesError, ListGrantsStoreError, ListNamespacesQuery, ListRoleMembersResult,
        ListRolesError, ListRolesPage, ListRolesResponse, ListTabularsError,
        ListTagAttachmentsError, ListTagAttachmentsResponse, ListTagDefinitionsError,
        ListTagDefinitionsResponse, ListUserRoleAssignmentsResult, LoadGenericTableError,
        LoadTableError, LoadTableResponse, LoadViewError, ManagedBy, MarkTabularAsDeletedError,
        MovedNamespace, NamespaceDropInfo, NamespaceId, NamespaceWithParent, ProjectId,
        ReboundRole, RemoveRoleMembersError, RemoveRoleMembersResult, RemoveTagError,
        RemoveUserRoleAssignmentsError, RemoveUserRoleAssignmentsResult, RenameTabularError,
        RenamedWarehouse, ResolveTasksError, ResolvedTask, ResolvedWarehouse, Result,
        RevokeSubtreeGrantsStoreError, Role, RoleId, RoleIdent, RoleMemberKind,
        RoleMembershipDirection, RoleMembershipEntry, RoleProviderId, SearchRoleResponse,
        SearchRolesError, SearchTabularError, ServerId, ServerInfo, SetTabularProtectionError,
        SetWarehouseDeletionProfileError, SetWarehouseFormatVersionPolicyError,
        SetWarehouseManagedByError, SetWarehouseProtectedError, SetWarehouseStatusError,
        StagedTableId, SyncFor, SyncRoleMembersError, SyncRoleMembersResult,
        SyncUserRoleAssignmentsError, SyncUserRoleAssignmentsResult, TableCommit, TableCreation,
        TableId, TableIdent, TableInfo, TabularId, TabularIdentBorrowed, TabularListFlags, Tag,
        TagAttachmentFilter, TagDefinition, TagDefinitionId, TagId, TagSource, TagTarget,
        TagWithName, TaskDetails, TaskList, Transaction, UpdateRoleError, UpdateTagDefinitionError,
        UpdateTagDefinitionRequest, UpdateWarehouseStorageProfileError, UpdatedNamespaceProperties,
        UpdatedWarehouseStorage, UserMembershipEntry, UserUpsertMode, ViewCommit, ViewId, ViewInfo,
        ViewOrTableDeletionInfo, ViewOrTableInfo, WarehouseFormatVersionPolicy, WarehouseId,
        WarehouseStatus,
        authn::UserId,
        authz::{
            AppliedGrants, GrantCandidate, GrantFilter, GrantResource, GrantRevokeCandidates,
            GrantSpec, ListGrantsResultPage, ListSubtreeGrantsResultPage, SubtreeGrantFilter,
            SubtreeGrantRoot, UserOrRoleId,
        },
        cache_invalidation::{BoxedCacheChangeLog, ChangeSet},
        idempotency::{IdempotencyCheck, IdempotencyInfo, IdempotencyKey},
        storage::StorageProfile,
        task_configs::TaskQueueConfigFilter,
        tasks::{
            CancelTasksFilter, EnqueueOutcome, MaterializedTick, PickTaskRequest,
            ProjectTaskScheduleState, RetryDecision, Task, TaskAttemptId, TaskCheckState,
            TaskDetailsScope, TaskFilter, TaskId, TaskInput, TaskQueueDemand,
            TaskQueueDemandRequest, TaskQueueName, TaskResolveScope, TaskSchedule,
            TaskScheduleFilter, TaskScheduleId, TaskScheduleStoreError, TaskScheduleUpsert,
            TriggerTaskScheduleError, UpsertTaskScheduleError,
        },
    },
};
use lakekeeper_io::Location;

use crate::{CatalogState, MariaDbBackend, MariaDbTransaction};

impl MariaDbBackend {
    pub async fn list_containers_with_grants_below_impl(
        principals: &[UserOrRoleId],
        containers: &[GrantResource],
        privileges: &[&str],
        catalog_state: CatalogState,
    ) -> Result<Vec<GrantResource>, ListGrantsStoreError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::grant::list_containers_with_grants_below(
            principals, containers, privileges, &mut conn,
        )
        .await
    }
}

#[async_trait::async_trait]
impl CatalogStore for MariaDbBackend {
    type Transaction = MariaDbTransaction;
    type State = CatalogState;

    async fn get_server_info(
        catalog_state: Self::State,
    ) -> std::result::Result<ServerInfo, ErrorModel> {
        crate::server::get_validation_data(&catalog_state.read_pool()).await
    }

    async fn bootstrap<'a>(
        terms_accepted: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<bool> {
        crate::server::bootstrap(terms_accepted, transaction).await
    }

    async fn reopen_for_bootstrap(catalog_state: Self::State) -> Result<ServerId> {
        crate::server::reopen_for_bootstrap(&catalog_state.write_pool()).await
    }

    async fn record_cache_changes_impl<'a>(
        change_set: &ChangeSet,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<(), CatalogBackendError> {
        crate::cache_change_log::record_cache_changes(change_set, transaction)
            .await
            .map_err(crate::dbutils::backend_error)
    }

    fn cache_change_log(catalog_state: Self::State) -> BoxedCacheChangeLog {
        Box::new(crate::cache_change_log::MariaDbCacheChangeLog::for_state(
            &catalog_state,
        ))
    }

    async fn prune_cache_change_log(
        catalog_state: Self::State,
        retention: std::time::Duration,
    ) -> std::result::Result<Option<u64>, CatalogBackendError> {
        crate::cache_change_log::prune(&catalog_state.write_pool(), retention)
            .await
            .map_err(crate::dbutils::backend_error)
    }

    async fn get_warehouse_by_name_impl(
        warehouse_name: &str,
        project_id: &ProjectId,
        catalog_state: CatalogState,
    ) -> std::result::Result<Option<ResolvedWarehouse>, CatalogGetWarehouseByNameError> {
        crate::warehouse::get_warehouse_by_name(
            warehouse_name,
            project_id,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_namespaces_impl<'a>(
        warehouse_id: WarehouseId,
        query: &ListNamespacesQuery,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<CatalogListNamespacesResponse, CatalogListNamespaceError> {
        crate::namespace::list_namespaces(warehouse_id, query, transaction).await
    }

    async fn create_namespace_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        request: CreateNamespaceRequest,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<NamespaceWithParent, CatalogCreateNamespaceError> {
        crate::namespace::create_namespace(warehouse_id, namespace_id, request, transaction).await
    }

    async fn get_namespaces_by_id_impl<'a, 'b, SOT>(
        warehouse_id: WarehouseId,
        namespaces: &[NamespaceId],
        state_or_transaction: &'b mut SOT,
    ) -> std::result::Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError>
    where
        SOT: lakekeeper::service::StateOrTransaction<
                Self::State,
                <Self::Transaction as lakekeeper::service::Transaction<Self::State>>::Transaction<
                    'a,
                >,
            >,
        'a: 'b,
    {
        use lakekeeper::service::StateOrTransactionEnum;
        match state_or_transaction.as_enum_mut() {
            StateOrTransactionEnum::State(state) => {
                let mut conn = state
                    .read_pool()
                    .acquire()
                    .await
                    .map_err(crate::dbutils::backend_error)?;
                crate::namespace::get_namespaces_by_id(warehouse_id, namespaces, &mut conn).await
            }
            StateOrTransactionEnum::Transaction(transaction) => {
                crate::namespace::get_namespaces_by_id(warehouse_id, namespaces, transaction).await
            }
        }
    }

    async fn get_namespaces_by_ident_impl<'a, 'b, SOT>(
        warehouse_id: WarehouseId,
        namespaces: &[&NamespaceIdent],
        state_or_transaction: &'b mut SOT,
    ) -> std::result::Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError>
    where
        SOT: lakekeeper::service::StateOrTransaction<
                Self::State,
                <Self::Transaction as lakekeeper::service::Transaction<Self::State>>::Transaction<
                    'a,
                >,
            >,
        'a: 'b,
    {
        use lakekeeper::service::StateOrTransactionEnum;
        match state_or_transaction.as_enum_mut() {
            StateOrTransactionEnum::State(state) => {
                let mut conn = state
                    .read_pool()
                    .acquire()
                    .await
                    .map_err(crate::dbutils::backend_error)?;
                crate::namespace::get_namespaces_by_name(warehouse_id, namespaces, &mut conn).await
            }
            StateOrTransactionEnum::Transaction(transaction) => {
                crate::namespace::get_namespaces_by_name(warehouse_id, namespaces, transaction)
                    .await
            }
        }
    }

    async fn drop_namespace_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        flags: NamespaceDropFlags,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<NamespaceDropInfo, CatalogNamespaceDropError> {
        crate::namespace::drop_namespace(warehouse_id, namespace_id, flags, transaction).await
    }

    async fn update_namespace_properties_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        updates: &HashMap<String, String>,
        removals: &[String],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<UpdatedNamespaceProperties, CatalogUpdateNamespacePropertiesError>
    {
        crate::namespace::update_namespace_properties(
            warehouse_id,
            namespace_id,
            updates,
            removals,
            transaction,
        )
        .await
    }

    async fn create_table_impl<'a>(
        table_creation: TableCreation<'_>,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<(TableInfo, Option<StagedTableId>), CreateTableError> {
        crate::tabular::table::create_table(table_creation, transaction).await
    }

    async fn rename_tabular_impl(
        warehouse_id: WarehouseId,
        source_id: TabularId,
        source_namespace_id: NamespaceId,
        destination_namespace_id: NamespaceId,
        source: &TableIdent,
        destination: &TableIdent,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ViewOrTableInfo, RenameTabularError> {
        crate::tabular::rename_tabular(
            warehouse_id,
            source_id,
            source_namespace_id,
            destination_namespace_id,
            source,
            destination,
            transaction,
        )
        .await
    }

    async fn drop_tabular_impl<'a>(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Location, DropTabularError> {
        crate::tabular::drop_tabular(warehouse_id, tabular_id, force, None, transaction).await
    }

    async fn get_tabular_infos_by_ident_impl(
        warehouse_id: WarehouseId,
        tabulars: &[TabularIdentBorrowed<'_>],
        list_flags: TabularListFlags,
        catalog_state: Self::State,
    ) -> std::result::Result<HashMap<TableIdent, ViewOrTableInfo>, GetTabularInfoError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tabular::get_tabular_infos_by_idents(warehouse_id, tabulars, list_flags, &mut conn)
            .await
    }

    async fn get_tabular_infos_by_id_impl(
        warehouse_id: WarehouseId,
        tabulars: &[TabularId],
        list_flags: TabularListFlags,
        catalog_state: Self::State,
    ) -> std::result::Result<Vec<ViewOrTableInfo>, GetTabularInfoError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tabular::get_tabular_infos_by_ids(warehouse_id, tabulars, list_flags, &mut conn)
            .await
    }

    async fn get_tabular_infos_by_s3_location_impl(
        warehouse_id: WarehouseId,
        location: &Location,
        list_flags: TabularListFlags,
        catalog_state: Self::State,
    ) -> std::result::Result<Option<ViewOrTableInfo>, GetTabularInfoByLocationError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tabular::get_tabular_infos_by_s3_location(
            warehouse_id,
            location,
            list_flags,
            &mut conn,
        )
        .await
    }

    async fn load_tables_impl<'a>(
        warehouse_id: WarehouseId,
        tables: impl IntoIterator<Item = TableId> + Send,
        include_deleted: bool,
        filters: &LoadTableFilters,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Vec<LoadTableResponse>, LoadTableError> {
        crate::tabular::table::load_tables(
            warehouse_id,
            tables,
            include_deleted,
            filters,
            transaction,
        )
        .await
    }

    async fn clear_tabular_deleted_at_impl(
        tabular_ids: &[TabularId],
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<Vec<ViewOrTableDeletionInfo>, ClearTabularDeletedAtError> {
        crate::tabular::clear_tabular_deleted_at(tabular_ids, warehouse_id, transaction).await
    }

    async fn clear_tabular_deleted_at_for_tasks_impl(
        tabular_ids: &[TabularId],
        task_ids: &[TaskId],
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<Vec<ViewOrTableDeletionInfo>, ClearTabularDeletedAtError> {
        crate::tabular::clear_tabular_deleted_at_for_tasks(
            tabular_ids,
            task_ids,
            warehouse_id,
            transaction,
        )
        .await
    }

    async fn mark_tabular_as_deleted_impl(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ViewOrTableInfo, MarkTabularAsDeletedError> {
        crate::tabular::mark_tabular_as_deleted(warehouse_id, tabular_id, force, None, transaction)
            .await
    }

    async fn commit_table_transaction_impl<'a>(
        warehouse_id: WarehouseId,
        commits: impl IntoIterator<Item = TableCommit> + Send,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<Vec<TableInfo>, CommitTableTransactionError> {
        crate::tabular::table::commit_table_transaction(warehouse_id, commits, transaction).await
    }

    async fn create_roles_impl<'a>(
        project_id: &ProjectId,
        roles_to_create: Vec<CatalogCreateRoleRequest<'_>>,
        on_conflict: lakekeeper::service::OnRoleConflict,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<Role>, CreateRoleError> {
        crate::role::create_roles(project_id, roles_to_create, on_conflict, transaction).await
    }

    async fn update_role_impl<'a>(
        project_id: &ProjectId,
        role_id: RoleId,
        role_name: &str,
        description: Option<&str>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Role, UpdateRoleError> {
        crate::role::update_role(project_id, role_id, role_name, description, transaction).await
    }

    async fn set_role_source_system_impl<'a>(
        project_id: &ProjectId,
        role_id: RoleId,
        request: &UpdateRoleSourceSystemRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<ReboundRole, UpdateRoleError> {
        crate::role::update_role_source_system(project_id, role_id, request, transaction).await
    }

    async fn list_roles_impl(
        project_id: Option<&ProjectId>,
        filter: CatalogListRolesByIdFilter<'_>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListRolesResponse, ListRolesError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::role::list_roles(project_id, filter, pagination, &mut conn).await
    }

    async fn delete_roles_impl<'a>(
        project_id: Option<&ProjectId>,
        filter: lakekeeper::service::CatalogListRolesByIdFilter<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<RoleId>, CatalogBackendError> {
        crate::role::delete_roles(project_id, filter, transaction).await
    }

    async fn lock_role_and_count_grants_impl<'a>(
        project_id: &ProjectId,
        role_id: RoleId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<u64, DeleteRoleError> {
        crate::role::lock_role_and_count_grants(project_id, role_id, transaction).await
    }

    async fn search_role_impl(
        project_id: &ProjectId,
        search_term: &str,
        catalog_state: Self::State,
    ) -> Result<SearchRoleResponse, SearchRolesError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::role::search_role(project_id, search_term, &mut conn).await
    }

    async fn list_roles_by_idents_in_projects_impl(
        project_ids: &[&ProjectId],
        idents: &[&RoleIdent],
        catalog_state: Self::State,
    ) -> Result<Vec<Role>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::role::list_roles_by_idents_in_projects(project_ids, idents, &mut conn).await
    }

    async fn apply_grants_impl<'a>(
        writes: &[GrantSpec],
        deletes: &[GrantSpec],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<AppliedGrants, ApplyGrantsStoreError> {
        crate::grant::apply_grants(writes, deletes, transaction).await
    }

    async fn insert_grants_impl<'a>(
        writes: &[GrantSpec],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
        crate::grant::insert_grants(writes, transaction).await
    }

    async fn delete_grants_for_user_impl<'a>(
        user_id: &UserId,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
        crate::grant::delete_grants_for_user(user_id, transaction).await
    }

    async fn list_grants_impl(
        filter: &GrantFilter,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListGrantsResultPage, ListGrantsStoreError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::grant::list_grants(filter, pagination, &mut conn).await
    }

    async fn list_grants_in_subtree_impl(
        root: SubtreeGrantRoot,
        filter: &SubtreeGrantFilter,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListSubtreeGrantsResultPage, ListGrantsStoreError> {
        // Ceiling and page from the primary: the revoke compares `as-of` against primary-stamped
        // `created_at`, and a lagging replica would end the walk early.
        let mut conn = catalog_state
            .write_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        let bounds = crate::grant::SubtreeBounds::of(pagination, filter.created_before)?;
        let as_of = match bounds.ceiling {
            Some(pinned) => pinned,
            None => crate::pagination::to_token_precision(
                crate::grant::resolve_ceiling(filter.created_before, &mut conn).await?,
            ),
        };
        crate::grant::list_grants_in_subtree(root, filter, bounds.page, as_of, &mut conn).await
    }

    async fn count_subtree_namespaces_impl(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        catalog_state: Self::State,
    ) -> Result<u64, ListGrantsStoreError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::grant::count_subtree_namespaces(warehouse_id, namespace_id, &mut conn).await
    }

    async fn select_subtree_grant_candidates_impl(
        root: SubtreeGrantRoot,
        filter: &SubtreeGrantFilter,
        limit: usize,
        catalog_state: Self::State,
    ) -> Result<GrantRevokeCandidates, ListGrantsStoreError> {
        // The primary: this read decides what a delete removes and whether the subtree is clear.
        let mut conn = catalog_state
            .write_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::grant::select_subtree_grant_candidates(root, filter, limit, &mut conn).await
    }

    async fn revoke_grant_candidates_impl<'a>(
        root: SubtreeGrantRoot,
        candidates: &[GrantCandidate],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Vec<GrantSpec>, RevokeSubtreeGrantsStoreError> {
        crate::grant::revoke_grant_candidates(root, candidates, transaction).await
    }

    async fn list_grants_on_resources_impl(
        principals: &[UserOrRoleId],
        resources: &[GrantResource],
        catalog_state: Self::State,
    ) -> Result<Vec<GrantSpec>, ListGrantsStoreError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::grant::list_grants_on_resources(principals, resources, &mut conn).await
    }

    async fn create_tag_definition_impl<'a>(
        project_id: &ProjectId,
        request: CatalogCreateTagDefinitionRequest<'_>,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<TagDefinition, CreateTagDefinitionError> {
        crate::tag::create_tag_definition(project_id, request, transaction).await
    }

    async fn get_tag_definition_impl(
        project_id: &ProjectId,
        tag_definition_id: TagDefinitionId,
        catalog_state: Self::State,
    ) -> Result<Option<TagDefinition>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tag::get_tag_definition(project_id, tag_definition_id, &mut conn).await
    }

    async fn get_tag_definition_by_name_impl(
        project_id: &ProjectId,
        name: &str,
        catalog_state: Self::State,
    ) -> Result<Option<TagDefinition>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tag::get_tag_definition_by_name(project_id, name, &mut conn).await
    }

    async fn list_tag_definitions_impl(
        project_id: &ProjectId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListTagDefinitionsResponse, ListTagDefinitionsError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tag::list_tag_definitions(project_id, pagination, &mut conn).await
    }

    async fn get_tag_allowed_values_impl(
        tag_definition_id: TagDefinitionId,
        catalog_state: Self::State,
    ) -> Result<Vec<String>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tag::get_tag_allowed_values(tag_definition_id, &mut conn).await
    }

    async fn update_tag_definition_impl<'a>(
        project_id: &ProjectId,
        tag_definition_id: TagDefinitionId,
        request: UpdateTagDefinitionRequest<'_>,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<(TagDefinition, Vec<String>), UpdateTagDefinitionError> {
        crate::tag::update_tag_definition(project_id, tag_definition_id, request, transaction).await
    }

    async fn delete_tag_definition_impl<'a>(
        project_id: &ProjectId,
        tag_definition_id: TagDefinitionId,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<(), DeleteTagDefinitionError> {
        crate::tag::delete_tag_definition(project_id, tag_definition_id, transaction).await
    }

    async fn apply_tag_impl<'a>(
        tag_id: TagId,
        tag_definition_id: TagDefinitionId,
        target: TagTarget,
        value: Option<&str>,
        source: TagSource,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<(Tag, bool), ApplyTagError> {
        crate::tag::apply_tag(
            tag_id,
            tag_definition_id,
            target,
            value,
            source,
            transaction,
        )
        .await
    }

    async fn remove_tag_impl<'a>(
        tag_id: TagId,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<(), RemoveTagError> {
        crate::tag::remove_tag(tag_id, transaction).await
    }

    async fn remove_tag_for_target_impl<'a>(
        target: TagTarget,
        tag_definition_id: TagDefinitionId,
        source: TagSource,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Option<Tag>, RemoveTagError> {
        crate::tag::remove_tag_for_target(target, tag_definition_id, source, transaction).await
    }

    async fn list_tags_for_target_impl(
        target: TagTarget,
        catalog_state: Self::State,
    ) -> Result<Vec<TagWithName>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tag::list_tags_for_target(target, &mut conn).await
    }

    async fn list_tags_on_targets_impl(
        targets: &[TagTarget],
        catalog_state: Self::State,
    ) -> Result<Vec<TagWithName>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tag::list_tags_on_targets(targets, &mut conn).await
    }

    async fn list_column_tags_for_tabular_impl(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        catalog_state: Self::State,
    ) -> Result<Vec<TagWithName>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tag::list_column_tags_for_tabular(warehouse_id, tabular_id, &mut conn).await
    }

    async fn list_tag_attachments_impl(
        tag_definition_id: TagDefinitionId,
        filter: &TagAttachmentFilter,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListTagAttachmentsResponse, ListTagAttachmentsError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tag::list_tag_attachments(tag_definition_id, filter, pagination, &mut conn).await
    }

    async fn list_effective_tag_candidates_impl(
        target: TagTarget,
        catalog_state: Self::State,
    ) -> Result<Vec<EffectiveTagCandidate>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tag::list_effective_tag_candidates(target, &mut conn).await
    }

    async fn sync_role_members_by_ident_impl<'a>(
        project_id: &ProjectId,
        role: &CatalogRoleForAssignment<'_>,
        members: &[CatalogUserRoleAssignmentUser<'_>],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<SyncRoleMembersResult, SyncRoleMembersError> {
        let unique = lakekeeper::service::UniqueMembers::try_from_slice(members)
            .map_err(CatalogBackendError::new_unexpected)?;
        crate::role_assignment::sync_role_members_by_ident(project_id, role, unique, transaction)
            .await
    }

    async fn sync_user_role_assignments_by_provider_impl<'a>(
        user: &CatalogUserRoleAssignmentUser<'_>,
        sync_for: SyncFor,
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        roles: &[CatalogRoleForAssignment<'_>],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<SyncUserRoleAssignmentsResult, SyncUserRoleAssignmentsError> {
        let unique = lakekeeper::service::UniqueRoles::try_from_slice(roles)
            .map_err(CatalogBackendError::new_unexpected)?;
        crate::role_assignment::sync_user_role_assignments_by_provider(
            user,
            sync_for,
            project_id,
            provider_id,
            unique,
            transaction,
        )
        .await
    }

    async fn list_role_assignments_for_user_impl(
        user_id: &UserId,
        catalog_state: Self::State,
    ) -> Result<ListUserRoleAssignmentsResult, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::role_assignment::list_role_assignments_for_user(user_id, &mut conn).await
    }

    async fn list_role_assignments_for_role_impl(
        role_id: RoleId,
        catalog_state: Self::State,
    ) -> Result<Option<ListRoleMembersResult>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::role_assignment::list_role_assignments_for_role(role_id, &mut conn).await
    }

    async fn list_role_ancestors_impl(
        role_ids: &[RoleId],
        catalog_state: Self::State,
    ) -> Result<HashMap<RoleId, Vec<AssignedRole>>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::role_assignment::list_role_ancestors(role_ids, &mut conn).await
    }

    async fn list_direct_role_assignments_for_user_impl(
        user_id: &UserId,
        catalog_state: Self::State,
    ) -> Result<Vec<AssignedRole>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::role_assignment::list_direct_role_assignments_for_user(user_id, &mut conn).await
    }

    async fn list_role_assignments_for_role_by_ident_impl(
        project_id: &ProjectId,
        role_ident: &RoleIdent,
        catalog_state: Self::State,
    ) -> Result<Option<ListRoleMembersResult>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::role_assignment::list_role_assignments_for_role_by_ident(
            project_id, role_ident, &mut conn,
        )
        .await
    }

    async fn add_role_members_impl<'a>(
        project_id: &ArcProjectId,
        parent_role_id: RoleId,
        member_role_ids: &[RoleId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<AddRoleMembersResult, AddRoleMembersError> {
        crate::role_assignment::add_role_members(
            project_id,
            parent_role_id,
            member_role_ids,
            lakekeeper::CONFIG.role.max_nesting_depth,
            transaction,
        )
        .await
    }

    async fn remove_role_members_impl<'a>(
        parent_role_id: RoleId,
        member_role_ids: &[RoleId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<RemoveRoleMembersResult, RemoveRoleMembersError> {
        crate::role_assignment::remove_role_members(parent_role_id, member_role_ids, transaction)
            .await
    }

    async fn add_user_role_assignments_impl<'a>(
        project_id: &ArcProjectId,
        role_id: RoleId,
        user_ids: &[UserId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<AddUserRoleAssignmentsResult, AddUserRoleAssignmentsError> {
        crate::role_assignment::add_user_role_assignments(
            project_id,
            role_id,
            user_ids,
            transaction,
        )
        .await
    }

    async fn remove_user_role_assignments_impl<'a>(
        role_id: RoleId,
        user_ids: &[UserId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<RemoveUserRoleAssignmentsResult, RemoveUserRoleAssignmentsError> {
        crate::role_assignment::remove_user_role_assignments(role_id, user_ids, transaction).await
    }

    async fn list_role_memberships_impl(
        role_id: RoleId,
        direction: RoleMembershipDirection,
        catalog_state: Self::State,
    ) -> Result<Vec<RoleMembershipEntry>, CatalogBackendError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::role_assignment::list_role_memberships(role_id, direction, &mut conn).await
    }

    async fn affected_users_for_membership_edges_impl<'a>(
        member_role_ids: &[RoleId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<UserId>, CatalogBackendError> {
        let member_uuids: Vec<uuid::Uuid> = member_role_ids.iter().map(|r| **r).collect();
        crate::role_assignment::affected_users_for_membership_edges(&member_uuids, transaction)
            .await
    }

    async fn expire_role_assignment_syncs_impl<'a>(
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        user_ids: &[UserId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<(), CatalogBackendError> {
        crate::role_assignment::expire_role_assignment_syncs(
            project_id,
            provider_id,
            user_ids,
            transaction,
        )
        .await
    }

    async fn list_direct_role_members_page(
        project_id: &ProjectId,
        role_id: RoleId,
        type_filter: Option<RoleMemberKind>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListCatalogRoleMembersPage> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error acquiring a connection"))?;
        crate::role_assignment::list_direct_role_members_page(
            project_id,
            role_id,
            type_filter,
            pagination,
            &mut conn,
        )
        .await
    }

    async fn list_direct_role_member_of_page(
        project_id: &ProjectId,
        role_id: RoleId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListRolesPage> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error acquiring a connection"))?;
        crate::role_assignment::list_direct_role_member_of_page(
            project_id, role_id, pagination, &mut conn,
        )
        .await
    }

    async fn list_direct_user_roles_page(
        project_id: &ProjectId,
        user_id: &UserId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<Option<ListRolesPage>> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error acquiring a connection"))?;
        crate::role_assignment::list_direct_user_roles_page(
            project_id, user_id, pagination, &mut conn,
        )
        .await
    }

    async fn list_transitive_role_members_page(
        project_id: &ProjectId,
        role_id: RoleId,
        type_filter: Option<RoleMemberKind>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListCatalogRoleMembersPage> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error acquiring a connection"))?;
        crate::role_assignment::list_transitive_role_members_page(
            project_id,
            role_id,
            type_filter,
            pagination,
            &mut conn,
        )
        .await
    }

    async fn list_transitive_user_roles_page(
        project_id: &ProjectId,
        user_id: &UserId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<Option<ListRolesPage>> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error acquiring a connection"))?;
        crate::role_assignment::list_transitive_user_roles_page(
            project_id, user_id, pagination, &mut conn,
        )
        .await
    }

    async fn list_transitive_role_member_of_page(
        project_id: &ProjectId,
        role_id: RoleId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListRolesPage> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error acquiring a connection"))?;
        crate::role_assignment::list_transitive_role_member_of_page(
            project_id, role_id, pagination, &mut conn,
        )
        .await
    }

    async fn list_user_membership_entries(
        user_ids: &[UserId],
        catalog_state: Self::State,
    ) -> Result<Vec<UserMembershipEntry>> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error acquiring a connection"))?;
        crate::role_assignment::list_user_membership_entries(user_ids, &mut conn).await
    }

    async fn create_or_update_user<'a>(
        user_id: &UserId,
        name: &str,
        email: Option<&str>,
        last_updated_with: UserLastUpdatedWith,
        user_type: UserType,
        mode: UserUpsertMode,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<CreateOrUpdateUserResponse> {
        crate::user::create_or_update_user(
            user_id,
            name,
            email,
            last_updated_with,
            user_type,
            mode,
            transaction,
        )
        .await
    }

    async fn search_user(
        search_term: &str,
        catalog_state: Self::State,
    ) -> Result<SearchUserResponse> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error acquiring a connection"))?;
        crate::user::search_user(search_term, &mut conn).await
    }

    async fn list_user(
        filter_user_id: Option<Vec<UserId>>,
        filter_name: Option<String>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListUsersResponse> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error acquiring a connection"))?;
        crate::user::list_users(filter_user_id, filter_name, pagination, &mut conn).await
    }

    async fn delete_user_impl<'a>(
        user_id: UserId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<DeletedUser>> {
        crate::user::delete_user(user_id, transaction).await
    }

    async fn create_warehouse_impl<'a>(
        project_id: &ProjectId,
        request: CatalogCreateWarehouseRequest,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, CatalogCreateWarehouseError> {
        crate::warehouse::create_warehouse(project_id, request, transaction).await
    }

    async fn create_project<'a>(
        project_id: &ProjectId,
        project_name: String,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<()> {
        crate::project::create_project(project_id, project_name, transaction).await
    }

    async fn delete_project_impl<'a>(
        project_id: &ProjectId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<UserId>> {
        crate::project::delete_project(project_id, transaction).await
    }

    async fn get_project<'a>(
        project_id: &ProjectId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<GetProjectResponse>> {
        crate::project::get_project(project_id, transaction).await
    }

    async fn list_projects(
        project_ids: Option<HashSet<ProjectId>>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<GetProjectResponse>> {
        crate::project::list_projects(project_ids, transaction).await
    }

    async fn get_endpoint_statistics(
        project_id: ArcProjectId,
        warehouse_id: WarehouseFilter,
        range_specifier: TimeWindowSelector,
        status_codes: Option<&[u16]>,
        catalog_state: Self::State,
    ) -> Result<EndpointStatisticsResponse> {
        crate::statistics::list_statistics(
            project_id,
            warehouse_id,
            status_codes,
            range_specifier,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_warehouses_impl(
        project_id: &ProjectId,
        status_filter: Option<Vec<WarehouseStatus>>,
        catalog_state: Self::State,
    ) -> std::result::Result<Vec<ResolvedWarehouse>, CatalogListWarehousesError> {
        crate::warehouse::list_warehouses(project_id, status_filter, &catalog_state.read_pool())
            .await
    }

    async fn get_warehouse_by_id_impl<'a>(
        warehouse_id: WarehouseId,
        state: Self::State,
    ) -> std::result::Result<Option<ResolvedWarehouse>, CatalogGetWarehouseByIdError> {
        crate::warehouse::get_warehouse_by_id(warehouse_id, &state.read_pool()).await
    }

    async fn get_warehouse_stats(
        warehouse_id: WarehouseId,
        pagination_query: PaginationQuery,
        state: Self::State,
    ) -> Result<WarehouseStatisticsResponse> {
        crate::statistics::get_warehouse_stats(&state.read_pool(), warehouse_id, pagination_query)
            .await
    }

    async fn delete_warehouse_impl<'a>(
        warehouse_id: WarehouseId,
        query: DeleteWarehouseQuery,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<DeletedWarehouse, CatalogDeleteWarehouseError> {
        crate::warehouse::delete_warehouse(warehouse_id, query, transaction).await
    }

    async fn rename_warehouse_impl<'a>(
        warehouse_id: WarehouseId,
        new_name: &str,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<RenamedWarehouse, CatalogRenameWarehouseError> {
        crate::warehouse::rename_warehouse(warehouse_id, new_name, transaction).await
    }

    async fn set_warehouse_deletion_profile_impl<'a>(
        warehouse_id: WarehouseId,
        deletion_profile: &TabularDeleteProfile,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseDeletionProfileError> {
        crate::warehouse::set_warehouse_deletion_profile(
            warehouse_id,
            deletion_profile,
            transaction,
        )
        .await
    }

    async fn rename_project<'a>(
        project_id: &ProjectId,
        new_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<()> {
        crate::project::rename_project(project_id, new_name, transaction).await
    }

    async fn set_warehouse_status_impl<'a>(
        warehouse_id: WarehouseId,
        status: WarehouseStatus,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseStatusError> {
        crate::warehouse::set_warehouse_status(warehouse_id, status, transaction).await
    }

    async fn update_storage_profile_impl<'a>(
        warehouse_id: WarehouseId,
        storage_profile: StorageProfile,
        storage_secret_id: Option<SecretId>,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<UpdatedWarehouseStorage, UpdateWarehouseStorageProfileError> {
        crate::warehouse::update_storage_profile(
            warehouse_id,
            storage_profile,
            storage_secret_id,
            transaction,
        )
        .await
    }

    async fn create_view_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        view_ident: &TableIdent,
        request: &ViewMetadata,
        metadata_location: &Location,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ViewInfo, CreateViewError> {
        crate::tabular::view::create_view(
            warehouse_id,
            namespace_id,
            metadata_location,
            transaction,
            view_ident.name.as_str(),
            request,
        )
        .await
    }

    async fn load_view_impl<'a>(
        warehouse_id: WarehouseId,
        view_id: ViewId,
        include_deleted: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<CatalogView, LoadViewError> {
        crate::tabular::view::load_view(warehouse_id, view_id, include_deleted, transaction).await
    }

    async fn commit_view_impl<'a>(
        ViewCommit {
            namespace_id,
            warehouse_id,
            previous_view,
            new_view,
        }: ViewCommit<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ViewInfo, CommitViewError> {
        crate::tabular::view::commit_existing_view(
            warehouse_id,
            namespace_id,
            &new_view.metadata_location,
            &previous_view.metadata_location,
            transaction,
            &new_view.metadata,
        )
        .await
    }

    async fn search_tabular_impl(
        warehouse_id: WarehouseId,
        search_term: &str,
        catalog_state: Self::State,
    ) -> std::result::Result<CatalogSearchTabularResponse, SearchTabularError> {
        let mut conn = catalog_state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tabular::search_tabular(warehouse_id, search_term, &mut conn).await
    }

    async fn list_tabulars_impl(
        warehouse_id: WarehouseId,
        namespace_id: Option<NamespaceId>,
        list_flags: TabularListFlags,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
        typ: Option<TabularType>,
        pagination_query: PaginationQuery,
    ) -> std::result::Result<PaginatedMapping<TabularId, ViewOrTableDeletionInfo>, ListTabularsError>
    {
        crate::tabular::list_tabulars(
            warehouse_id,
            namespace_id,
            list_flags,
            typ.map(Into::into),
            pagination_query,
            transaction,
        )
        .await
    }

    async fn set_tabular_protected_impl(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        protect: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ViewOrTableInfo, SetTabularProtectionError> {
        crate::tabular::set_tabular_protected(warehouse_id, tabular_id, protect, transaction).await
    }

    async fn set_namespace_protected_impl(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        protect: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<NamespaceWithParent, CatalogSetNamespaceProtectedError> {
        crate::namespace::set_namespace_protected(warehouse_id, namespace_id, protect, transaction)
            .await
    }

    async fn move_namespace_impl(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        destination: &NamespaceIdent,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<MovedNamespace, CatalogMoveNamespaceError> {
        crate::namespace::move_namespace(
            warehouse_id,
            namespace_id,
            destination,
            force,
            transaction,
        )
        .await
    }

    /// Every write spells a namespace path as its parent stores it, and the schema is created
    /// that way, so no row needs repairing.
    async fn repair_namespace_path_casing_impl(
        _transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<u64, CatalogBackendError> {
        Ok(0)
    }

    /// The copies of a namespace path in tabulars are foreign keys onto the namespace row, so
    /// they follow it and cannot differ from it.
    async fn repair_tabular_namespace_path_casing_impl(
        _transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<u64, CatalogBackendError> {
        Ok(0)
    }

    async fn set_warehouse_protected_impl(
        warehouse_id: WarehouseId,
        protect: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseProtectedError> {
        crate::warehouse::set_warehouse_protection(warehouse_id, protect, transaction).await
    }

    async fn set_warehouse_format_version_policy_impl(
        warehouse_id: WarehouseId,
        policy: &WarehouseFormatVersionPolicy,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseFormatVersionPolicyError> {
        crate::warehouse::set_warehouse_format_version_policy(warehouse_id, policy, transaction)
            .await
    }

    async fn set_warehouse_managed_by_impl<'a>(
        warehouse_id: WarehouseId,
        managed_by: ManagedBy,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseManagedByError> {
        crate::warehouse::set_warehouse_managed_by(warehouse_id, managed_by, transaction).await
    }

    async fn ensure_warehouse_spec_mutable_impl<'a>(
        warehouse_id: WarehouseId,
        bypass: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<(), EnsureWarehouseSpecMutableError> {
        crate::warehouse::ensure_warehouse_spec_mutable(warehouse_id, bypass, transaction).await
    }

    async fn pick_new_task_impl(
        request: PickTaskRequest<'_>,
        state: Self::State,
    ) -> Result<Option<Task>> {
        let PickTaskRequest {
            queue_name,
            legacy_queue_names,
            default_max_time_since_last_heartbeat,
            retry_policy,
            resource_demand,
        } = request;
        crate::tasks::pick_task_with_retry_policy(
            &state.write_pool(),
            queue_name,
            legacy_queue_names,
            default_max_time_since_last_heartbeat,
            retry_policy,
            resource_demand,
        )
        .await
    }

    async fn task_queue_demand_impl(
        request: TaskQueueDemandRequest<'_>,
        state: Self::State,
    ) -> std::result::Result<TaskQueueDemand, CatalogBackendError> {
        crate::tasks::task_queue_demand(&state.read_pool(), request).await
    }

    async fn task_queue_oldest_due_impl(
        request: TaskQueueDemandRequest<'_>,
        state: Self::State,
    ) -> std::result::Result<Option<chrono::DateTime<chrono::Utc>>, CatalogBackendError> {
        crate::tasks::task_queue_oldest_due(&state.read_pool(), request).await
    }

    async fn resolve_tasks_impl(
        scope: TaskResolveScope,
        task_ids: &[TaskId],
        state: Self::State,
    ) -> Result<Vec<ResolvedTask>, ResolveTasksError> {
        let mut conn = state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tasks::resolve_tasks(scope, task_ids, &mut conn).await
    }

    async fn record_task_success_impl(
        id: TaskAttemptId,
        message: Option<&str>,
        transaction: &mut <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        crate::tasks::record_success(id, transaction, message).await
    }

    async fn record_task_failure_impl(
        id: TaskAttemptId,
        error_details: &str,
        max_retries: i32,
        retry_decision: &RetryDecision,
        transaction: &mut <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        crate::tasks::record_failure(id, max_retries, retry_decision, error_details, transaction)
            .await
    }

    async fn get_task_details_impl(
        task_id: TaskId,
        scope: TaskDetailsScope,
        num_attempts: u16,
        state: Self::State,
    ) -> Result<Option<TaskDetails>, GetTaskDetailsError> {
        let mut conn = state
            .read_pool()
            .acquire()
            .await
            .map_err(crate::dbutils::backend_error)?;
        crate::tasks::get_task_details(task_id, scope, num_attempts, &mut conn).await
    }

    async fn list_tasks_impl(
        filter: &TaskFilter,
        query: &ListTasksRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<TaskList> {
        crate::tasks::list_tasks(filter, query, transaction).await
    }

    async fn enqueue_tasks_impl(
        queue_name: &'static TaskQueueName,
        tasks: Vec<TaskInput>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<TaskId>> {
        let queued = crate::tasks::queue_task_batch(transaction, queue_name, tasks).await?;
        tracing::trace!("Queued {} tasks", queued.len());
        Ok(queued)
    }

    async fn enqueue_task_impl(
        queue_name: &'static TaskQueueName,
        task: TaskInput,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<EnqueueOutcome> {
        crate::tasks::enqueue_task(transaction, queue_name, task).await
    }

    async fn reparent_pending_task_impl(
        queue_name: &TaskQueueName,
        legacy_queue_names: &[&TaskQueueName],
        task_id: TaskId,
        new_parent: TaskId,
        task_data: serde_json::Value,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<bool> {
        crate::tasks::reparent_pending_task(
            transaction,
            queue_name,
            legacy_queue_names,
            task_id,
            new_parent,
            task_data,
        )
        .await
    }

    async fn upsert_task_schedule_impl(
        schedule: TaskScheduleUpsert,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<TaskSchedule, UpsertTaskScheduleError> {
        crate::task_schedule::upsert_task_schedule(transaction, schedule).await
    }

    async fn list_task_schedules_impl(
        filter: &TaskScheduleFilter,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<TaskSchedule>, TaskScheduleStoreError> {
        crate::task_schedule::list_task_schedules(transaction, filter).await
    }

    async fn delete_task_schedule_impl(
        schedule_id: TaskScheduleId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<bool, TaskScheduleStoreError> {
        crate::task_schedule::delete_task_schedule(transaction, schedule_id).await
    }

    async fn list_project_task_schedule_states_impl(
        queue_name: &TaskQueueName,
        schedule_key: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<ProjectTaskScheduleState>, TaskScheduleStoreError> {
        crate::task_schedule::list_project_task_schedule_states(
            transaction,
            queue_name,
            schedule_key,
        )
        .await
    }

    async fn delete_warehouse_task_schedules_impl(
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<(), TaskScheduleStoreError> {
        crate::task_schedule::delete_warehouse_task_schedules(transaction, warehouse_id).await
    }

    async fn trigger_task_schedule_impl(
        schedule_id: TaskScheduleId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<EnqueueOutcome, TriggerTaskScheduleError> {
        crate::task_schedule::trigger_task_schedule(transaction, schedule_id).await
    }

    async fn materialize_due_task_schedules_impl(
        limit: i64,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<MaterializedTick>, TaskScheduleStoreError> {
        crate::task_schedule::materialize_due_task_schedules(transaction, limit).await
    }

    async fn cancel_scheduled_tasks_impl(
        queue_name: Option<&TaskQueueName>,
        legacy_queue_names: &[&TaskQueueName],
        filter: CancelTasksFilter,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        crate::tasks::cancel_scheduled_tasks(
            transaction,
            filter,
            queue_name,
            legacy_queue_names,
            force,
        )
        .await
    }

    async fn check_and_heartbeat_task_impl(
        id: TaskAttemptId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
        progress: f32,
        execution_details: Option<serde_json::Value>,
    ) -> Result<TaskCheckState> {
        crate::tasks::check_and_heartbeat_task(transaction, id, progress, execution_details).await
    }

    async fn stop_tasks_impl(
        task_ids: &[TaskId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        crate::tasks::request_tasks_stop(transaction, task_ids).await
    }

    async fn run_tasks_at_impl(
        task_ids: &[TaskId],
        scheduled_for: Option<chrono::DateTime<chrono::Utc>>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        crate::tasks::reschedule_tasks_for(transaction, task_ids, scheduled_for).await
    }

    async fn set_task_queue_config_impl(
        project_id: ArcProjectId,
        warehouse_id: Option<WarehouseId>,
        queue_name: &TaskQueueName,
        config: &SetTaskQueueConfigRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        crate::tasks::set_task_queue_config(
            transaction,
            queue_name,
            project_id,
            warehouse_id,
            config,
        )
        .await
    }

    async fn get_task_queue_config_impl(
        filter: &TaskQueueConfigFilter,
        queue_name: &TaskQueueName,
        state: Self::State,
    ) -> Result<Option<GetTaskQueueConfigResponse>> {
        let mut conn = state
            .read_pool()
            .acquire()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Failed to get task queue config"))?;
        crate::tasks::get_task_queue_config(&mut conn, filter, queue_name).await
    }

    async fn cleanup_task_logs_older_than(
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
        retention_period: Duration,
        project_id: &ProjectId,
    ) -> Result<()> {
        crate::tasks::cleanup_task_logs_older_than(transaction, retention_period, project_id).await
    }

    async fn check_idempotency_key_impl(
        warehouse_id: WarehouseId,
        key: &IdempotencyKey,
        endpoint: EndpointFlat,
        state: Self::State,
    ) -> Result<IdempotencyCheck> {
        // The primary: a retry after a timeout is exactly when a replica lags.
        crate::idempotency::check_idempotency_key(warehouse_id, key, endpoint, &state.write_pool())
            .await
    }

    async fn try_insert_idempotency_key_impl<'a>(
        warehouse_id: WarehouseId,
        info: &IdempotencyInfo,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<bool> {
        crate::idempotency::try_insert_idempotency_key(warehouse_id, info, transaction).await
    }

    async fn create_generic_table_impl<'a>(
        creation: GenericTableCreation,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableInfo, CreateGenericTableError> {
        crate::tabular::generic_table::create_generic_table(creation, transaction).await
    }

    async fn load_generic_table_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        table_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableInfo, LoadGenericTableError> {
        crate::tabular::generic_table::load_generic_table(
            warehouse_id,
            namespace_id,
            table_name,
            transaction,
        )
        .await
    }

    async fn load_generic_table_by_id_impl<'a>(
        warehouse_id: WarehouseId,
        generic_table_id: lakekeeper::service::GenericTableId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableInfo, LoadGenericTableError> {
        crate::tabular::generic_table::load_generic_table_by_id(
            warehouse_id,
            generic_table_id,
            transaction,
        )
        .await
    }

    async fn list_generic_tables_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        namespace_ident: &iceberg::NamespaceIdent,
        page_size: Option<i64>,
        page_token: Option<&str>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<
        PaginatedMapping<GenericTableId, GenericTableListEntry>,
        ListGenericTablesError,
    > {
        crate::tabular::generic_table::list_generic_tables(
            warehouse_id,
            namespace_id,
            namespace_ident,
            page_size,
            page_token,
            transaction,
        )
        .await
    }

    async fn drop_generic_table_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        table_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableId, DropGenericTableError> {
        crate::tabular::generic_table::drop_generic_table(
            warehouse_id,
            namespace_id,
            table_name,
            transaction,
        )
        .await
    }
}
