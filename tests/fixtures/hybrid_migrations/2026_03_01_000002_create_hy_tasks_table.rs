use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("hy_tasks", |table| {
            table.id();
            table.big_integer("tenant_id");
            table.big_integer("project_id");
            table.string("body");
        })
        .await?;
    tx.query(
        "ALTER TABLE hy_tasks ADD CONSTRAINT hy_tasks_project_fk \
         FOREIGN KEY (project_id) REFERENCES hy_projects (id)",
    )
    .unprepared()
    .await?;
    tenancy::rls::enable(tx, &tenancy::rls::Policy::new("hy_tasks")).await
}
