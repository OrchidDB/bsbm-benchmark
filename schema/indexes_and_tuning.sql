-- PostgreSQL 18.7 tuning (m7a.8xlarge: 32 vCPU / 128 GiB)
-- Place in /etc/postgresql/18/main/conf.d/99-bsbm.conf:
--   listen_addresses = '*'
--   max_connections = 300
--   shared_buffers = 32GB
--   effective_cache_size = 96GB
--   work_mem = 32MB
--   maintenance_work_mem = 4GB
--   random_page_cost = 1.1
--   effective_io_concurrency = 200
--   jit = off
--   max_parallel_workers_per_gather = 0
--   max_wal_size = 16GB
--   checkpoint_timeout = 30min

-- Verified NOT NULL constraints (0 NULLs across all 16M BSBM 100M rows):
ALTER TABLE product
  ALTER COLUMN label SET NOT NULL,
  ALTER COLUMN producer SET NOT NULL,
  ALTER COLUMN propertynum1 SET NOT NULL,
  ALTER COLUMN propertynum2 SET NOT NULL;
ALTER TABLE offer
  ALTER COLUMN product SET NOT NULL,
  ALTER COLUMN vendor SET NOT NULL,
  ALTER COLUMN price SET NOT NULL,
  ALTER COLUMN validto SET NOT NULL,
  ALTER COLUMN deliverydays SET NOT NULL;
ALTER TABLE review
  ALTER COLUMN product SET NOT NULL,
  ALTER COLUMN person SET NOT NULL,
  ALTER COLUMN language SET NOT NULL,
  ALTER COLUMN reviewdate SET NOT NULL,
  ALTER COLUMN title SET NOT NULL;
ALTER TABLE vendor
  ALTER COLUMN label SET NOT NULL,
  ALTER COLUMN country SET NOT NULL,
  ALTER COLUMN homepage SET NOT NULL;
ALTER TABLE person
  ALTER COLUMN name SET NOT NULL,
  ALTER COLUMN country SET NOT NULL,
  ALTER COLUMN mbox_sha1sum SET NOT NULL;

-- 4 covering indexes + 4 high-selectivity partial indexes on top of stock BSBM 100M indexes:
CREATE INDEX product_nr_cover ON product (nr) INCLUDE (propertynum1, propertynum2, propertynum3, label, propertytex1);
CREATE INDEX product_prop12 ON product (propertynum1, propertynum2) INCLUDE (nr, label);
CREATE INDEX product_label_prop12 ON product (label, nr) INCLUDE (propertynum1, propertynum2);
CREATE INDEX offer_prod_valid ON offer (product, validto) INCLUDE (nr, vendor, price, deliverydays);
CREATE INDEX review_prod_lang ON review (product, language, reviewdate DESC) INCLUDE (nr, person, title, rating1, rating2);
CREATE INDEX vendor_de_cover ON vendor (nr) INCLUDE (label) WHERE country = 'DE';
CREATE INDEX vendor_us_nr ON vendor (nr) WHERE country = 'US';
CREATE INDEX offer_deliv_le3 ON offer (product, validto, price) INCLUDE (nr, vendor) WHERE deliverydays <= 3;
CREATE INDEX review_en_prod_date ON review (product, reviewdate DESC) INCLUDE (nr, person, title, rating1, rating2, rating3, rating4) WHERE language = 'en';
CREATE STATISTICS product_p12_stat (dependencies, ndistinct, mcv) ON propertynum1, propertynum2 FROM product;
VACUUM ANALYZE;

-- 4 Flink-materialized sink tables (schemas & queries compiled via `cypher-lean --unified cypher flink`):
CREATE TABLE bsbm_mat_product_feat_props AS
SELECT p.nr::BIGINT AS nr, pfp.productfeature::BIGINT AS productfeature, p.label,
       p.propertynum1::BIGINT AS propertynum1, p.propertynum2::BIGINT AS propertynum2
FROM product p
JOIN productfeatureproduct pfp ON p.nr = pfp.product;
ALTER TABLE bsbm_mat_product_feat_props ADD PRIMARY KEY (nr, productfeature);
CREATE INDEX idx_mat_pfp_nr_cover ON bsbm_mat_product_feat_props (nr) INCLUDE (productfeature, propertynum1, propertynum2);
CREATE INDEX idx_mat_pfp_feat_props ON bsbm_mat_product_feat_props (productfeature, propertynum1, propertynum2) INCLUDE (nr, label);

CREATE TABLE bsbm_mat_review_person AS
SELECT r.nr, r.product, r.language, r.title, r.text, r.reviewdate,
       p.nr AS person_nr, p.name AS person_name,
       r.rating1, r.rating2, r.rating3, r.rating4
FROM review r
JOIN person p ON r.person = p.nr;
ALTER TABLE bsbm_mat_review_person ADD PRIMARY KEY (nr);
CREATE INDEX idx_mat_rev_prod_lang_date ON bsbm_mat_review_person (product, language, reviewdate DESC);

CREATE TABLE bsbm_mat_offer_vendor AS
SELECT o.nr, o.product, o.price, o.deliverydays, o.validto, v.country
FROM offer o
JOIN vendor v ON o.vendor = v.nr;
ALTER TABLE bsbm_mat_offer_vendor ADD PRIMARY KEY (nr);
CREATE INDEX idx_mat_ov_prod_ctry_deliv ON bsbm_mat_offer_vendor (product, country, deliverydays, validto) INCLUDE (nr, price);

CREATE TABLE bsbm_mat_offer_product_vendor AS
SELECT o.nr, p.nr AS product_nr, p.label AS product_label,
       v.label AS vendor_label, v.homepage AS vendor_homepage,
       o.offerwebpage, o.price, o.deliverydays, o.validto
FROM offer o
JOIN product p ON o.product = p.nr
JOIN vendor v ON o.vendor = v.nr;
ALTER TABLE bsbm_mat_offer_product_vendor ADD PRIMARY KEY (nr);

VACUUM ANALYZE bsbm_mat_product_feat_props, bsbm_mat_review_person, bsbm_mat_offer_vendor, bsbm_mat_offer_product_vendor;
