use std::collections::HashMap;

use super::list_outputs::{bind_all, push_page, short_page_total};
#[cfg(test)]
use super::StoreBusyReason;
use super::WriteOne;

use super::{
    commit, AuthId, Error, FindCertificatesArgs, ListCertificatesArgs, ListCertificatesResult,
    RelinquishCertificateArgs, Result, Row, StorageSqlx, TableCertificate, TableCertificateField,
    Utc,
};
use crate::storage::sqlx::internalize_action::{
    validate_array_bound, MAXIMUM_WALLET_COLLECTION_ITEMS,
};
use crate::storage::sqlx::stored_rows::{counted, get, Unreadable};

impl StorageSqlx {
    // =========================================================================
    // Certificate Repository
    // =========================================================================

    /// Find certificates matching criteria, each with its fields where
    /// `include_fields` is true. One whose fields cannot all be read is left
    /// out whole.
    pub async fn find_certificates_internal(
        &self,
        user_id: i64,
        args: &FindCertificatesArgs,
    ) -> Result<Vec<TableCertificate>> {
        let mut sql = String::from(
            r#"
            SELECT certificate_id, user_id, type, serial_number, certifier, subject,
                   verifier, revocation_outpoint, signature, created_at, updated_at
            FROM certificates
            WHERE user_id = ? AND is_deleted = 0
            "#,
        );

        if let Some(ref certifiers) = args.certifiers {
            if !certifiers.is_empty() {
                let placeholders: Vec<&str> = certifiers.iter().map(|_| "?").collect();
                sql.push_str(&format!(" AND certifier IN ({})", placeholders.join(",")));
            }
        }

        if let Some(ref types) = args.types {
            if !types.is_empty() {
                let placeholders: Vec<&str> = types.iter().map(|_| "?").collect();
                sql.push_str(&format!(" AND type IN ({})", placeholders.join(",")));
            }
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

        if let Some(ref certifiers) = args.certifiers {
            for certifier in certifiers {
                query = query.bind(certifier);
            }
        }

        if let Some(ref types) = args.types {
            for t in types {
                query = query.bind(t);
            }
        }

        if let Some(ref since) = args.base.since {
            query = query.bind(since);
        }
        let rows = bind_all(query, page).fetch_all(&self.reader).await?;

        let mut left = Unreadable::default();
        let mut found = left.each(&rows, |row| {
            Ok(TableCertificate {
                certificate_id: get(row, "certificate_id")?,
                user_id: get(row, "user_id")?,
                cert_type: get(row, "type")?,
                serial_number: get(row, "serial_number")?,
                certifier: get(row, "certifier")?,
                subject: get(row, "subject")?,
                verifier: get(row, "verifier")?,
                revocation_outpoint: get(row, "revocation_outpoint")?,
                signature: get(row, "signature")?,
                created_at: get(row, "created_at")?,
                updated_at: get(row, "updated_at")?,
                fields: None,
            })
        })?;
        if args.include_fields == Some(true) && !found.is_empty() {
            self.read_fields_of(user_id, &mut found, &mut left).await?;
        }
        left.warn();
        Ok(found)
    }

    /// Gives each of `certificates` its fields, by name, in one statement for
    /// all of them: no index leads with the certificate, so a statement for
    /// each would go over every field the store holds each time. A certificate
    /// with a field that cannot be read is taken out, the field noted in `left`.
    async fn read_fields_of(
        &self,
        user_id: i64,
        certificates: &mut Vec<TableCertificate>,
        left: &mut Unreadable,
    ) -> Result<()> {
        let ids: Vec<i64> = certificates.iter().map(|c| c.certificate_id).collect();
        let rows = sqlx::query(
            r#"
            SELECT certificate_field_id, certificate_id, user_id, field_name, field_value,
                   master_key, created_at, updated_at
            FROM certificate_fields
            WHERE user_id = ? AND certificate_id IN (SELECT value FROM json_each(?))
            ORDER BY field_name
            "#,
        )
        .bind(user_id)
        .bind(serde_json::to_string(&ids)?)
        .fetch_all(&self.reader)
        .await?;

        // `None` for a certificate with a field that cannot be read.
        let mut fields: HashMap<i64, Option<Vec<TableCertificateField>>> =
            ids.into_iter().map(|id| (id, Some(Vec::new()))).collect();
        for row in &rows {
            let certificate_id: i64 = get(row, "certificate_id")?;
            let read = || -> Result<_> {
                Ok(TableCertificateField {
                    certificate_field_id: get(row, "certificate_field_id")?,
                    certificate_id,
                    user_id: get(row, "user_id")?,
                    field_name: get(row, "field_name")?,
                    field_value: get(row, "field_value")?,
                    master_key: get(row, "master_key")?,
                    created_at: get(row, "created_at")?,
                    updated_at: get(row, "updated_at")?,
                })
            };
            let Some(of) = fields.get_mut(&certificate_id) else {
                continue;
            };
            match left.or_left(read())? {
                Some(field) => {
                    if let Some(of) = of {
                        of.push(field);
                    }
                }
                None => *of = None,
            }
        }
        certificates.retain_mut(|certificate| {
            certificate.fields = fields.remove(&certificate.certificate_id).flatten();
            certificate.fields.is_some()
        });
        Ok(())
    }

    /// Find certificate fields for a given certificate.
    pub async fn find_certificate_fields(
        &self,
        certificate_id: i64,
    ) -> Result<Vec<TableCertificateField>> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM certificate_fields
            WHERE certificate_id = ?
            ORDER BY field_name
            "#,
        )
        .bind(certificate_id)
        .fetch_all(self.pool())
        .await?;

        let fields = rows
            .iter()
            .map(|row| {
                let now = chrono::Utc::now();
                Ok(TableCertificateField {
                    certificate_field_id: get(row, "certificate_field_id")?,
                    certificate_id: get(row, "certificate_id")?,
                    user_id: get(row, "user_id")?,
                    field_name: get(row, "field_name")?,
                    field_value: get(row, "field_value")?,
                    master_key: get(row, "master_key")?,
                    created_at: row.try_get("created_at").unwrap_or(now),
                    updated_at: row.try_get("updated_at").unwrap_or(now),
                })
            })
            .collect::<Result<_>>()?;

        Ok(fields)
    }
}

impl StorageSqlx {
    pub(super) async fn list_certificates_impl(
        &self,
        auth: &AuthId,
        args: ListCertificatesArgs,
    ) -> Result<ListCertificatesResult> {
        use bsv_rs::wallet::CertificateResult;
        use indexmap::IndexMap;

        let user_id = self.user_id_of(auth).await?;

        // validateListCertificatesArgs (ts-stack@edf6e03 validationHelpers.ts
        // 1189-1211): validateArray's bound (105-114) on certifiers at 1195,
        // then on types at 1198 (#309).
        validate_array_bound(
            args.certifiers.len(),
            "certifiers",
            MAXIMUM_WALLET_COLLECTION_ITEMS,
        )?;
        validate_array_bound(args.types.len(), "types", MAXIMUM_WALLET_COLLECTION_ITEMS)?;

        // The wallet's door refuses a limit outside 1..=10000; the reference's
        // storage passes the validated limit through (listCertificates.ts:14), no clamp (#226).
        let limit = args.limit.unwrap_or(10);
        let offset = args.offset.unwrap_or(0);

        // Build query with filters
        let mut sql = String::from(
            r#"
            SELECT certificate_id, type, serial_number, certifier, subject,
                   verifier, revocation_outpoint, signature
            FROM certificates
            WHERE user_id = ? AND is_deleted = 0
            "#,
        );

        // Add certifiers filter
        if !args.certifiers.is_empty() {
            let placeholders: Vec<&str> = args.certifiers.iter().map(|_| "?").collect();
            sql.push_str(&format!(" AND certifier IN ({})", placeholders.join(",")));
        }

        // Add types filter
        if !args.types.is_empty() {
            let placeholders: Vec<&str> = args.types.iter().map(|_| "?").collect();
            sql.push_str(&format!(" AND type IN ({})", placeholders.join(",")));
        }

        sql.push_str(" ORDER BY certificate_id ASC LIMIT ? OFFSET ?");

        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);

        for certifier in &args.certifiers {
            query = query.bind(certifier);
        }
        for cert_type in &args.types {
            query = query.bind(cert_type);
        }

        query = query.bind(i64::from(limit)).bind(i64::from(offset));

        let rows = query.fetch_all(&self.reader).await?;

        // Get total count
        let mut count_sql = String::from(
            r#"
            SELECT COUNT(*) as total FROM certificates
            WHERE user_id = ? AND is_deleted = 0
            "#,
        );

        if !args.certifiers.is_empty() {
            let placeholders: Vec<&str> = args.certifiers.iter().map(|_| "?").collect();
            count_sql.push_str(&format!(" AND certifier IN ({})", placeholders.join(",")));
        }

        if !args.types.is_empty() {
            let placeholders: Vec<&str> = args.types.iter().map(|_| "?").collect();
            count_sql.push_str(&format!(" AND type IN ({})", placeholders.join(",")));
        }

        let mut count_query = sqlx::query(sqlx::AssertSqlSafe(count_sql)).bind(user_id);
        for certifier in &args.certifiers {
            count_query = count_query.bind(certifier);
        }
        for cert_type in &args.types {
            count_query = count_query.bind(cert_type);
        }

        let count_row = count_query.fetch_one(&self.reader).await?;
        let total: i64 = get(&count_row, "total")?;

        // Build certificate results with fields
        let mut certificates: Vec<CertificateResult> = Vec::new();

        // One that cannot be read, or a field of it, is left out whole.
        let mut left = Unreadable::default();
        for row in &rows {
            let read = || -> Result<_> {
                let certificate = bsv_rs::wallet::WalletCertificate {
                    certificate_type: get(row, "type")?,
                    subject: get(row, "subject")?,
                    serial_number: get(row, "serial_number")?,
                    certifier: get(row, "certifier")?,
                    revocation_outpoint: get(row, "revocation_outpoint")?,
                    signature: get(row, "signature")?,
                    fields: Default::default(),
                };
                let verifier: Option<String> = get(row, "verifier")?;
                Ok((get::<i64>(row, "certificate_id")?, certificate, verifier))
            };
            let Some((certificate_id, mut certificate, verifier)) = left.or_left(read())? else {
                continue;
            };

            // Get certificate fields
            let fields_sql = r#"
                SELECT certificate_id, field_name, field_value, master_key
                FROM certificate_fields
                WHERE certificate_id = ? AND user_id = ?
            "#;
            let field_rows = sqlx::query(fields_sql)
                .bind(certificate_id)
                .bind(user_id)
                .fetch_all(&self.reader)
                .await?;

            let read = |row| -> Result<(String, String, String)> {
                Ok((
                    get(row, "field_name")?,
                    get(row, "field_value")?,
                    get(row, "master_key")?,
                ))
            };
            let held: Result<Vec<_>> = field_rows.iter().map(read).collect();
            let Some(held) = left.or_left(held)? else {
                continue;
            };

            let mut fields: IndexMap<String, String> = IndexMap::new();
            let mut keyring: IndexMap<String, String> = IndexMap::new();
            for (field_name, field_value, master_key) in held {
                fields.insert(field_name.clone(), field_value);
                if !master_key.is_empty() {
                    keyring.insert(field_name, master_key);
                }
            }
            certificate.fields = crate::seeded::seeded(&fields);

            certificates.push(CertificateResult {
                certificate,
                keyring: if keyring.is_empty() {
                    None
                } else {
                    Some(crate::seeded::seeded(&keyring))
                },
                verifier,
            });
        }
        left.warn();

        // BRC-100's total, the certificates matching the criteria (BRCs@5119a9b
        // wallet/0100.md:2294), by listOutputs' three branches (#686). The
        // reference's listCertificates.ts:67 (ts-stack@edf6e03) answers a short
        // page's length alone, the offset ignored: 1 at offset 2 over three.
        // Limit 0 answers the count: BRC-100's total and the reference's own
        // branch (0 < 0 is false at listCertificates.ts:67) agree there; the
        // wallet's door refuses limit 0 (#226), so only a direct storage call
        // reaches this.
        let total_certificates = if limit == 0 {
            counted(total)
        } else {
            short_page_total(counted(certificates.len()), limit, offset).unwrap_or(counted(total))
        };

        Ok(ListCertificatesResult {
            total_certificates,
            certificates,
        })
    }

    pub(super) async fn insert_certificate_impl(
        &self,
        auth: &AuthId,
        certificate: TableCertificate,
    ) -> Result<i64> {
        let (store, user_id) = self.caller(auth).await?;

        // Verify the certificate belongs to this user
        if certificate.user_id != user_id {
            return Err(Error::AccessDenied(
                "Certificate user_id does not match auth".to_string(),
            ));
        }

        let now = Utc::now();

        let result = sqlx::query(
            r#"
            INSERT INTO certificates (user_id, type, serial_number, certifier, subject, verifier, revocation_outpoint, signature, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&certificate.cert_type)
        .bind(&certificate.serial_number)
        .bind(&certificate.certifier)
        .bind(&certificate.subject)
        .bind(&certificate.verifier)
        .bind(&certificate.revocation_outpoint)
        .bind(&certificate.signature)
        .bind(now)
        .bind(now)
        .write_on(&store)
        .await?;

        Ok(result.last_insert_rowid())
    }

    pub(super) async fn insert_certificate_field_impl(
        &self,
        auth: &AuthId,
        field: TableCertificateField,
    ) -> Result<i64> {
        let (store, user_id) = self.caller(auth).await?;

        // Verify the field belongs to this user
        if field.user_id != user_id {
            return Err(Error::AccessDenied(
                "Certificate field user_id does not match auth".to_string(),
            ));
        }

        let now = Utc::now();

        let result = sqlx::query(
            r#"
            INSERT INTO certificate_fields (certificate_id, user_id, field_name, field_value, master_key, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(field.certificate_id)
        .bind(user_id)
        .bind(&field.field_name)
        .bind(&field.field_value)
        .bind(&field.master_key)
        .bind(now)
        .bind(now)
        .write_on(&store)
        .await?;

        Ok(result.last_insert_rowid())
    }

    pub(super) async fn insert_certificate_with_fields_impl(
        &self,
        auth: &AuthId,
        certificate: TableCertificate,
        fields: Vec<TableCertificateField>,
    ) -> Result<i64> {
        let (store, user_id) = self.caller(auth).await?;
        if certificate.user_id != user_id {
            return Err(Error::AccessDenied(
                "Certificate user_id does not match auth".to_string(),
            ));
        }
        if fields.iter().any(|f| f.user_id != user_id) {
            return Err(Error::AccessDenied(
                "Certificate field user_id does not match auth".to_string(),
            ));
        }

        let now = Utc::now();

        // One write transaction: the certificate and every field, or none.
        let mut tx = store.write_tx().await?;
        let certificate_id = sqlx::query(
            r#"
            INSERT INTO certificates (user_id, type, serial_number, certifier, subject, verifier, revocation_outpoint, signature, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&certificate.cert_type)
        .bind(&certificate.serial_number)
        .bind(&certificate.certifier)
        .bind(&certificate.subject)
        .bind(&certificate.verifier)
        .bind(&certificate.revocation_outpoint)
        .bind(&certificate.signature)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .last_insert_rowid();

        for field in &fields {
            #[cfg(test)]
            if self.take_busy_next_certificate_field() {
                return Err(Error::StoreBusy {
                    reason: StoreBusyReason::SqliteBusy { code: 5 },
                });
            }
            sqlx::query(
                r#"
                INSERT INTO certificate_fields (certificate_id, user_id, field_name, field_value, master_key, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                "#,
            )
            .bind(certificate_id)
            .bind(user_id)
            .bind(&field.field_name)
            .bind(&field.field_value)
            .bind(&field.master_key)
            .bind(now)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        commit(tx).await?;

        Ok(certificate_id)
    }

    pub(super) async fn relinquish_certificate_impl(
        &self,
        auth: &AuthId,
        args: RelinquishCertificateArgs,
    ) -> Result<i64> {
        let (store, user_id) = self.caller(auth).await?;
        let mut tx = store.write_tx().await?;
        // ts-stack@edf6e03 StorageProvider.ts:1356-1369 includes deleted rows in verifyOne.
        let certificate_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT certificate_id FROM certificates \
             WHERE user_id = ? AND type = ? AND certifier = ? AND serial_number = ? LIMIT 2",
        )
        .bind(user_id)
        .bind(&args.certificate_type)
        .bind(&args.certifier)
        .bind(&args.serial_number)
        .fetch_all(&mut *tx)
        .await?;
        let [certificate_id] = certificate_ids.as_slice() else {
            return Err(Error::SdkError(bsv_rs::Error::WalletRefusal {
                class: bsv_rs::WalletRefusalClass::BadRequest,
                message: "Result must exist and be unique.".into(),
            }));
        };

        let now = Utc::now();

        // Soft delete by setting is_deleted = 1
        let result = sqlx::query(
            r#"
            UPDATE certificates
            SET is_deleted = 1, updated_at = ?
            WHERE certificate_id = ?
            "#,
        )
        .bind(now)
        .bind(certificate_id)
        .execute(&mut *tx)
        .await?;
        commit(tx).await?;

        Ok(counted(result.rows_affected()).into())
    }
}
