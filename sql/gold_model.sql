--dim_customer
CREATE OR REPLACE VIEW gold.dim_customer AS
SELECT
  to_hex(md5(to_utf8(cast(c.customerid as varchar)))) AS customer_key,
  c.storeid,
  c.personid,
  c.customerid,
  c.territoryid,
  o.accountnumber
FROM silver.customer c
LEFT JOIN (
  SELECT customerid, max(accountnumber) AS accountnumber
  FROM silver.salesorderheader
  GROUP BY customerid
) o ON o.customerid = c.customerid;

--dim_product 
CREATE OR REPLACE VIEW gold.dim_product AS
SELECT
  to_hex(md5(to_utf8(cast(p.productid as varchar)))) AS product_key,
  p.productid,
  p.name,
  p.productnumber,
  p.color,
  p.size,
  p.weight,
  p.weightunitmeasurecode,
  p.listprice,
  p.standardcost,
  p.productline,
  p.class,
  p.style,
  cast(p.sellstartdate as timestamp)     AS sellstartdate,
  cast(p.sellenddate as timestamp)       AS sellenddate,
  cast(p.discontinueddate as timestamp)  AS discontinueddate,
  p.productsubcategoryid,
  psc.name AS productsubcategory_name,
  pc.productcategoryid,
  pc.name  AS productcategory_name
FROM silver.product p
LEFT JOIN silver.productsubcategory psc
  ON psc.productsubcategoryid = p.productsubcategoryid
LEFT JOIN silver.productcategory pc
  ON pc.productcategoryid = psc.productcategoryid;

--dim_dates
CREATE OR REPLACE VIEW gold.dim_dates AS
WITH bounds AS (
  SELECT
    cast(date_trunc('year', min(cast(orderdate as date))) as date) AS start_date,
    cast(date_add('day', -1, date_add('year', 1, date_trunc('year', max(greatest(
      cast(orderdate as date),
      coalesce(cast(shipdate as date), cast(orderdate as date)),
      coalesce(cast(duedate as date), cast(orderdate as date))
    ))))) as date) AS end_date
  FROM silver.salesorderheader
),
days AS (
  SELECT cast(d as date) AS d
  FROM bounds
  CROSS JOIN UNNEST(sequence(start_date, end_date, INTERVAL '1' DAY)) AS t(d)
)
SELECT
  cast(date_format(d, '%Y%m%d') as int) AS date_key,
  d                                     AS full_date,
  year(d)                               AS calendar_year,
  quarter(d)                            AS quarter_num,
  month(d)                              AS month_num,
  date_format(d, '%M')                  AS month_name,
  day(d)                                AS day_of_month,
  day_of_week(d)                        AS weekday_num,
  date_format(d, '%W')                  AS weekday_name,
  week(d)                               AS week_of_year,
  day_of_week(d) IN (6, 7)              AS is_weekend
FROM days;

--dim_salesterritory
CREATE OR REPLACE VIEW gold.dim_salesterritory AS
SELECT
  to_hex(md5(to_utf8(cast(territoryid as varchar)))) AS salesterritorykey,
  territoryid,
  name,
  "group" AS territory_group,
  countryregioncode
FROM silver.salesterritory;

--fact_sales
CREATE OR REPLACE VIEW gold.fact_sales AS
SELECT
  d.salesorderid,
  d.salesorderdetailid,
  cast(date_format(cast(h.orderdate as date), '%Y%m%d') as int) AS date_key,
  to_hex(md5(to_utf8(cast(h.customerid  as varchar)))) AS customer_key,
  to_hex(md5(to_utf8(cast(d.productid   as varchar)))) AS product_key,
  to_hex(md5(to_utf8(cast(h.territoryid as varchar)))) AS salesterritory_key,
  d.orderqty,
  d.unitprice,
  d.unitpricediscount,
  d.specialofferid,
  h.status,
  d.carriertrackingnumber
FROM silver.salesorderdetail d
JOIN silver.salesorderheader h
  ON h.salesorderid = d.salesorderid;