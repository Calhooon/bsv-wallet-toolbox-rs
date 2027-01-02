### Changed, breaking

- `find_certificates` with `include_fields` true answers each certificate's
  fields, in `TableCertificate::fields`, over `StorageSqlx`, a
  `WalletStorageManager` and `StorageClient` (#1174, #320).
  - `fields` is an `Option<Vec<TableCertificateField>>`: each field's name,
    value and master key as stored, in the order of their names, and an empty
    collection for a certificate that has none. With `include_fields` false or
    absent it is `None`, and the JSON of the certificate has no such key.
  - `StorageSqlx` reads the fields of a whole page in one statement more. A
    certificate with a field that cannot be read is left out whole and named in
    the call's one warning, as `listCertificates` leaves it.
  - `StorageClient` reads the fields a server's answer carries where
    `include_fields` is true. Where it is false or absent a certificate's
    `fields` is `None` whatever the answer carries: the key is not read.
  - A sync chunk carries fields in `certificateFields` alone: `StorageClient`
    sends and reads a chunk's certificates with no `fields` of their own.
  - `discover_by_identity_key` asks its store for no fields: its answer holds
    none of a stored certificate's.
  - Hosts: code that builds a `TableCertificate` by a literal adds
    `fields: None`. A stored JSON of one reads as before. `insert_certificate`
    stores and sends the certificate's own columns alone, whatever `fields`
    holds; to store a certificate with its fields call
    `insert_certificate_with_fields`. A server over a store of this crate
    answers the fields with no change to its own code.
