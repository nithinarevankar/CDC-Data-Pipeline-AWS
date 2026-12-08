
EXPECTED_COLUMNS = {
    "customer": [
        "customerid", "personid", "storeid", "territoryid", "rowguid", "modifieddate",
    ],
    "product": [
        "productid", "name", "productnumber", "makeflag", "finishedgoodsflag",
        "color", "safetystocklevel", "reorderpoint", "standardcost", "listprice",
        "size", "sizeunitmeasurecode", "weightunitmeasurecode", "weight",
        "daystomanufacture", "productline", "class", "style",
        "productsubcategoryid", "productmodelid", "sellstartdate", "sellenddate",
        "discontinueddate", "rowguid", "modifieddate",
    ],
    "productcategory": [
        "productcategoryid", "name", "rowguid", "modifieddate",
    ],
    "productsubcategory": [
        "productsubcategoryid", "productcategoryid", "name", "rowguid", "modifieddate",
    ],
    "salesorderdetail": [
        "salesorderid", "salesorderdetailid", "carriertrackingnumber", "orderqty",
        "productid", "specialofferid", "unitprice", "unitpricediscount",
         "rowguid", "modifieddate",
    ],
    "salesorderheader": [
    "salesorderid", "revisionnumber", "orderdate", "duedate", "shipdate",
    "status", "onlineorderflag", "purchaseordernumber",
    "customerid", "salespersonid", "territoryid", "billtoaddressid",
    "shiptoaddressid", "shipmethodid", "creditcardid", "creditcardapprovalcode",
    "currencyrateid", "subtotal", "taxamt", "freight", "totaldue",
    "comment", "accountnumber","rowguid", "modifieddate",
],
    "salesterritory": [
        "territoryid", "name", "countryregioncode", "group", "salesytd",
        "saleslastyear", "costytd", "costlastyear", "rowguid", "modifieddate",
    ],
}