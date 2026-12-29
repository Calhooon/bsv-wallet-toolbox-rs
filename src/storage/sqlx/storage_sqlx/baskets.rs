use super::list_outputs::{bind_all, push_page};
use super::{FindOutputBasketsArgs, Result, StorageSqlx, TableOutputBasket, Utc};
use crate::storage::sqlx::stored_rows::{self, DESIRED_UTXOS, LEAST_UTXO};

/// Writes the user's default basket on the caller's connection: its id.
pub(super) async fn insert_default_basket_on(
    conn: &mut sqlx::SqliteConnection,
    user_id: i64,
    now: chrono::DateTime<Utc>,
) -> Result<i64> {
    let result = sqlx::query(
        r#"
        INSERT INTO output_baskets (user_id, name, number_of_desired_utxos, minimum_desired_utxo_value, created_at, updated_at)
        VALUES (?, 'default', ?, ?, ?, ?)
        "#,
    )
    .bind(user_id)
    .bind(DESIRED_UTXOS)
    .bind(LEAST_UTXO)
    .bind(now)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(result.last_insert_rowid())
}

impl StorageSqlx {
    // =========================================================================
    // Output Basket Repository
    // =========================================================================

    /// Find output baskets for a user. One is deleted where `is_deleted` is 1,
    /// whatever else it holds.
    pub async fn find_output_baskets_internal(
        &self,
        user_id: i64,
        args: &FindOutputBasketsArgs,
    ) -> Result<Vec<TableOutputBasket>> {
        let mut sql = String::from(
            r#"
            SELECT basket_id, user_id, name, number_of_desired_utxos, minimum_desired_utxo_value,
                   created_at, updated_at
            FROM output_baskets
            WHERE user_id = ? AND is_deleted <> 1
            "#,
        );

        if args.name.is_some() {
            sql.push_str(" AND name = ?");
        }

        if args.base.since.is_some() {
            sql.push_str(" AND updated_at > ?");
        }

        // Order
        if args.base.order_descending.unwrap_or(false) {
            sql.push_str(" ORDER BY updated_at DESC");
        } else {
            sql.push_str(" ORDER BY updated_at ASC");
        }

        // Pagination
        let page = push_page(&mut sql, args.base.paged.as_ref());

        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);

        if let Some(ref name) = args.name {
            query = query.bind(name);
        }

        if let Some(ref since) = args.base.since {
            query = query.bind(since);
        }
        let rows = bind_all(query, page).fetch_all(&self.reader).await?;

        match args.name {
            Some(_) => rows.iter().map(stored_rows::basket).collect(),
            None => stored_rows::readable(&rows, stored_rows::basket),
        }
    }

    /// Find or create a default basket for a user.
    pub async fn find_or_create_default_basket(&self, user_id: i64) -> Result<TableOutputBasket> {
        // Try to find existing
        let args = FindOutputBasketsArgs {
            user_id: Some(user_id),
            name: Some("default".to_string()),
            ..Default::default()
        };

        let baskets = self.find_output_baskets_internal(user_id, &args).await?;

        if let Some(basket) = baskets.into_iter().next() {
            return Ok(basket);
        }

        // Create new default basket
        let now = Utc::now();

        let mut tx = self.of_user(user_id).write_tx().await?;
        let basket_id = insert_default_basket_on(&mut tx, user_id, now).await?;
        super::commit(tx).await?;

        Ok(TableOutputBasket {
            basket_id,
            user_id,
            name: "default".to_string(),
            number_of_desired_utxos: DESIRED_UTXOS,
            minimum_desired_utxo_value: LEAST_UTXO,
            created_at: now,
            updated_at: now,
        })
    }
}
