

DQ_RULES = {
    "customer": [
        "RowCount > 0",
        'IsPrimaryKey "customerid"',
        'IsComplete "territoryid"',
        'IsComplete "rowguid"',
        'IsComplete "modifieddate"',
        'Completeness "personid" > 0.5',
        'Completeness "storeid" > 0.05',
        'ColumnValues "customerid" > 0',
    ],

    "product": [
        "RowCount > 0",
        'IsPrimaryKey "productid"',
        'IsComplete "name"',
        'IsComplete "productnumber"',
        'IsUnique "productnumber"',
        'IsComplete "modifieddate"',
        'ColumnValues "standardcost" >= 0',
        'ColumnValues "listprice" >= 0',
        'ColumnValues "safetystocklevel" > 0',
        'ColumnValues "reorderpoint" > 0',
        'ColumnValues "daystomanufacture" >= 0',
        'ColumnValues "weight" >= 0',
        'ColumnValues "makeflag" in ["true", "false"]',
        'ColumnValues "finishedgoodsflag" in ["true", "false"]',
        'CustomSql "select count(*) from primary where sellenddate < sellstartdate" = 0',
    ],

    "productcategory": [
        "RowCount > 0",
        'IsPrimaryKey "productcategoryid"',
        'IsComplete "name"',
        'IsUnique "name"',
        'IsComplete "modifieddate"',
    ],

    "productsubcategory": [
        "RowCount > 0",
        'IsPrimaryKey "productsubcategoryid"',
        'IsComplete "productcategoryid"',   
        'IsComplete "name"',
        'IsUnique "name"',
        'IsComplete "modifieddate"',
    ],

    "salesorderdetail": [
        "RowCount > 0",
        'IsPrimaryKey "salesorderid" "salesorderdetailid"',
        'IsComplete "productid"',
        'IsComplete "orderqty"',
        'IsComplete "unitprice"',
        'IsComplete "modifieddate"',
        'ColumnValues "orderqty" > 0',
        'ColumnValues "unitprice" >= 0',
        'ColumnValues "unitpricediscount" between 0 and 1',
    ],

    "salesorderheader": [
        "RowCount > 0",
        'IsPrimaryKey "salesorderid"',
        'IsComplete "customerid"',
        'IsComplete "orderdate"',
        'IsComplete "duedate"',
        'IsComplete "modifieddate"',
        'ColumnValues "status" in [1, 2, 3, 4, 5, 6]',
        'ColumnValues "subtotal" >= 0',
        'ColumnValues "taxamt" >= 0',
        'ColumnValues "freight" >= 0',
        'ColumnValues "totaldue" >= 0',
        'ColumnValues "onlineorderflag" in ["true", "false"]',
 
        'CustomSql "select count(*) from primary where duedate < orderdate" = 0',
        'CustomSql "select count(*) from primary where shipdate < orderdate" = 0',
      
        'CustomSql "select count(*) from primary where abs(subtotal + taxamt + freight - totaldue) > 0.01" = 0',
    ],

    "salesterritory": [
        "RowCount > 0",
        'IsPrimaryKey "territoryid"',
        'IsComplete "name"',
        'IsUnique "name"',
        'IsComplete "countryregioncode"',
        'IsComplete "modifieddate"',
        'ColumnValues "salesytd" >= 0',
        'ColumnValues "saleslastyear" >= 0',
        'ColumnValues "costytd" >= 0',
        'ColumnValues "costlastyear" >= 0',
    ],
}


def build_ruleset(table: str) -> str:
    body = ",\n    ".join(DQ_RULES[table])
    return f"Rules = [\n    {body}\n]"