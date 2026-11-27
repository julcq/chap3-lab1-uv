Q1. Which component answered each of the two SHOW NAMESPACES commands? How can you tell?

SHOW NAMESPACES IN lab was answered by the Iceberg Hadoop catalog running inside the Spark session itself. There is no server: spark.sql.catalog.lab.type=hadoop with warehouse=s3a://<bucket>/warehouse makes Spark list the directories under that path directly in the S3 bucket. That is why it returns silver, the namespace we created in the previous lab.
SHOW NAMESPACES IN polaris was answered by the Polaris server. spark.sql.catalog.polaris.type=rest with uri=http://polaris:8181/api/catalog makes Spark send an HTTP request to Polaris's REST catalog API, and Polaris answers from its own metadata database (PostgreSQL), not from the bucket.
We can tell from the results: both point to the same bucket, but lab shows silver and polaris is empty. Polaris only knows what has been created or registered through it, so it does not discover the files that already exist in the bucket. The catalog type in the configuration (hadoop vs rest) is the other clue.

Q2. Where is the credential used: in the Spark session, in the bucket, or in a request to Polaris?

The credential is used in a request to Polaris. It is a clientId:clientSecret pair declared in the Spark session configuration (spark.sql.catalog.polaris.credential), but the Iceberg REST client sends it to Polaris's OAuth endpoint (/api/catalog/v1/oauth/tokens, grant_type=client_credentials, scope=PRINCIPAL_ROLE:ALL). Polaris returns a bearer token that Spark attaches to every following catalog request, and Polaris uses it to identify the principal (dev) and apply its roles and privileges.
It is not used against the bucket. Files in S3 are still read and written with the separate temporary S3 keys given to S3A (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN). The deployment has no credential vending on Ceph RGW, so Polaris governs access to the metadata (who may list, create, alter or read tables) but does not hand out storage credentials.

Q3. What did register_table write, in Polaris and in the bucket? Compare the number of objects under warehouse/silver/orders/ before and after.

In Polaris, register_table created a new table entry silver.orders in the namespace silver of my catalog, stored in Polaris's own metadata database. This entry holds the table's name and a pointer to its current metadata file, s3a://<bucket>/warehouse/silver/orders/metadata/v1.metadata.json.
In the bucket, it wrote nothing. The number of objects under warehouse/silver/orders/ was 5 before and 5 after (v1.metadata.json, version-hint.text, the manifest list, the manifest and the Parquet data file). Registration only adds a reference to files that already exist, with no copy of the data or the metadata.
The procedure returned the current snapshot (221708201169791466, 2829 records, 1 data file), and SELECT count(*) FROM polaris.silver.orders returned 2829, the same as lab.silver.orders. Polaris therefore reads the same existing files.

Q4. Why is it dangerous to keep writing to this table through the lab catalog once it is registered in polaris?

The same table is now known to two catalogs that each keep their own independent pointer to its current metadata. The Hadoop catalog lab finds the current version by itself, through version-hint.text in the bucket. Polaris keeps its pointer in its database, and still points to v1.metadata.json.
If I commit through lab, a new metadata version (v2.metadata.json) is written and only the Hadoop pointer moves. Polaris stays on the old version and returns stale data, without the new snapshot.
If both catalogs then commit, their histories diverge. Each builds its next version from its own view of the table, and neither can see the other's commit, so one set of changes can be lost.
A write through lab also bypasses Polaris's governance. Polaris does not see the operation, so its roles and privileges (RBAC) do not apply. From now on all writes must go through polaris, which makes Polaris the single source of truth.

Q5. Where did Polaris store the files for silver.users, and why?

Polaris stored them under s3://<bucket>/warehouse/silver/users/ (data/ for the Parquet file, metadata/ for the metadata). When a table is created through the REST catalog without an explicit location, Polaris builds the table location from the catalog's default base location (s3://<bucket>/warehouse/), followed by the namespace and the table name (silver/users).
This path is also the location of lab.silver.users from the Spark lab, so the files of both tables now sit in the same folder. They are told apart by their names: the Hadoop catalog wrote v1.metadata.json and version-hint.text, whereas Polaris wrote 00000-<uuid>.metadata.json, and there is no version-hint.text for it.

Q6. Both tables are in your bucket. What is the difference between "registered" and "created through Polaris" for the data files?

For a registered table (silver.orders), the data and metadata files already existed, written earlier by the Hadoop catalog. Registration copied nothing and wrote no file: Polaris only stores a pointer to v1.metadata.json. The layout and names stay those of the Hadoop catalog, and the files remain reachable and modifiable through lab, which is why double writes are dangerous.
For a table created through Polaris (silver.users), Polaris chose the location, Spark wrote new data files and a new metadata file there, and Polaris recorded the pointer to that metadata in its catalog on commit. Every following commit is a new <seq>-<uuid>.metadata.json file whose pointer is managed only by Polaris, so the table has a single source of truth.
In both cases the data files are ordinary Parquet files in my own bucket; Polaris never stores the data itself. The difference is who created the files and who controls the pointer to the current metadata.

Q7. Which metadata file records the change? Is it the same file that register_table pointed to?

The change is recorded in a new metadata file, warehouse/silver/users/metadata/00001-71b23403-…metadata.json. Iceberg metadata files are immutable: an ALTER TABLE ADD COLUMN does not edit the previous file (00000-e991f8c7-…), it writes the next version containing the new schema (with country) and Polaris then moves its pointer to it. It is a metadata-only change; no data file is rewritten.
It is not the file that register_table pointed to. That one was orders/metadata/v1.metadata.json, which belongs to a different table (silver.orders), was written by the Hadoop catalog and is untouched. The v1.metadata.json in the users/metadata/ folder belongs to the Hadoop table lab.silver.users. It is also unchanged, which is why DESCRIBE lab.silver.users still has no country column: each catalog follows its own pointer.

Q8. Which privilege does Polaris check for this statement?

ALTER TABLE ... ADD COLUMN is sent by Spark to Polaris as a table update (a commit that adds a new schema and makes it current). For that operation Polaris checks that the calling principal holds the privilege to update the table's metadata on silver.users, the TABLE_WRITE_PROPERTIES family (included in TABLE_FULL_METADATA).
The request is allowed because of the roles chain dev → principal role data_engineer → catalog role catalog_contributor. In my deployment this role holds three catalog-level privileges: CATALOG_MANAGE_ACCESS, CATALOG_MANAGE_METADATA and CATALOG_MANAGE_CONTENT. CATALOG_MANAGE_CONTENT is a broad privilege that covers all the content of the catalog, namespaces and tables included, so it implies the table-level privileges needed for the schema change.
Polaris therefore authorizes the change through RBAC (principal → principal role → catalog role → privilege), and the check happens on each request to the catalog, not in the bucket.

Q9. Which privilege is missing for the INSERT? Which privileges does catalog_reader provide?

The INSERT fails when Spark tries to commit the new snapshot to Polaris. Polaris answers 403 Forbidden: Principal 'analyst' with activated PrincipalRoles '[data_analyst]' and activated grants via '[data_analyst, catalog_reader]' is not authorized for op ADD_TABLE_SNAPSHOT. Adding a snapshot is a write to the table's data, so the missing privilege is TABLE_WRITE_DATA.
catalog_reader provides only three read privileges at catalog level: TABLE_READ_DATA, TABLE_READ_PROPERTIES and CATALOG_READ_PROPERTIES. They are enough to list namespaces and tables, load a table's metadata and read its data, which is why the SELECT works, but nothing in the role allows a commit.
The schema change fails the same way, on op ADD_TABLE_SCHEMA: updating the table's schema needs a write privilege on the table's metadata (TABLE_WRITE_PROPERTIES), which catalog_reader does not include. The check happens in Polaris, through the chain analyst → principal role data_analyst → catalog role catalog_reader, before anything is committed.

Q10. Check the snapshots of silver.orders as dev. Did the failed INSERT create one?

No. As dev, polaris.silver.orders.snapshots still shows a single snapshot (221708201169791466, operation append), and the table still has 2829 rows. The number of objects under warehouse/silver/orders/ is still 5.
The INSERT did not leave anything behind because Polaris refused the commit (ADD_TABLE_SNAPSHOT forbidden) and a snapshot only exists once the catalog accepts the commit that points the table to the new metadata. Spark wrote its data file first, then aborted the write (AppendDataExec ... aborting) and removed the file, so the bucket returned to its previous state.
This shows that authorization is enforced by Polaris on catalog operations (the commit), while the bucket itself is protected only by the S3 keys. Since this deployment has no credential vending, the S3 keys are the user's own and are not scoped by Polaris.


Compare the difference in the Git repository, which files are added?

The files added are the new metadata files written since the previous commit:
for silver/users: two Polaris metadata files (00000-e991f8c7-….metadata.json, the table creation, and 00001-71b23403-….metadata.json, the country column), plus the manifests (*-m0.avro) and snapshot manifest lists (snap-*.avro) of the two snapshots (the Hadoop one from the Spark lab and the Polaris one);
for silver/orders: a manifest and a snapshot manifest list (snap-221708201169791466-…avro), because the table was rebuilt before being registered in Polaris.
The two v1.metadata.json files appear as modified, not added, because the tables were recreated with new UUIDs and snapshots. version-hint.text is unchanged (it still contains 1).
The data files (data/*.parquet) are not committed; only metadata goes to Git.