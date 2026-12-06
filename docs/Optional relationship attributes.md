# UBKG-JKG: Optional relationship attributes
# Background
It is possible to define optional _attributes_ of a relationship in a JKG instance--i.e., 
* a relationship between Concept nodes
* a _coderel_ relationship between a Concept and a Term node 

A _relationship attribute_ corresponds to a set of properties assigned to a relationship.

# JSON Schema
The [JKG JSON schema](https://github.com/x-atlas-consortia/json-knowledge-graph/blob/main/JKG_Schema.json) specifies an optional relationship attribute named **evidence_class**.

The properties that comprise an optional relationship attribute are related and governed by rules.

# ETL rules

1. The JKG ETL looks for a **evidence_class** column in both the edge and node files:
   * If the **edge file** contains an "evidence_class" column, the ETL assigns the attribute's properties to the **non-CODE rel** that corresponds to the edge.
   * If the **node file** contains an "evidence_class" column, the ETL assigns the attribute's properties to the **CODE rel** linking the node's assigned Concept and the node's preferred term--i.e., the Term node linked to the Concept via a coderel with tty="PT".
2. If the value in the **evidence_class** column is numeric, the ETL:
   * assigns the numeric value to the **value** attribute field
   * assigns the string representation for the value to the **valuestr** field
3. If the value in the **evidence_class** column is a string, the ETL:
   * assigns **null** to the **value** attribute field
   * assigns the string value to the **valuestr** attribute field
4. If there is no **evidence_class** column, the ETL looks for a **value** column, assigning values to the **value** and/or **valuestr** fields of an attribute named **evidence_class**.
5. The ETL assigns optional values for the **lowerbound**, **upperbound**, and **unit** attribute fields. Currently,
   * **lowerbound** and **upperbound** are expected to be numeric
   * **unit** is expected to be a string

# Example JSON Structure

Following is a _interacts_with_ rel object from an import of the STRING SAB. 
The edge file for the STRING source included an **evidence_class** with a value of 457.

The evidence_class attribute corresponds to the set of keys in
the **properties** object of the entire relationship.
Both the **start** and **end** objects also have a **properties** object.
* valuestr
* value
* lowerbound
* upperbound
* unit

```azure
{
    "label": "interacts_with", 
    "start": {"properties": {"id": "UNIPROTKB:Q16654"}}, 
    "end": {"properties": {"id": "UNIPROTKB:Q16526"}}, 
    "properties": {
        "sab": "STRING", 
        "attribute": "evidence_class", 
        "valuestr": "457", 
        "value": 457, 
        "lowerbound": null,
        "upperbound": null, 
        "unit": ""
        }
}
```

# Attribute key descriptions
## attribute
Identifier for the attribute. 
Currently, the ETL recognizes only an "evidence_class" identifier.


## valuestr
String value property for the attribute. The value can be:
* blank
* a categorical string value (e.g., "lc50"; "likely pathogenic"; etc.)
* the string representation of the number in **value**--e.g., "50" if value is 50

## value
Numeric value property for the attribute. Can be null.

## lowerbound
Numeric lower bound property for the attribute value. Can be null.

## upperbound
Numeric upper bound property for the attribute value. Can be null.

### unit
String Unit property for the attribute value. Can be blank.

### relationships between properties
1. The _upperbound_, _lowerbound_, and _unit_ properties are intended to specify the attribute's _value_.
2. The _attribute_ property describes the entire set of properties.

The ETL script currently does not validate attribute properties--i.e., whether _value_ is 
between _lowerbound_ and _upperbound_.

# Current state of attributes for Data Distillery
SABs that are part of the Data Distillery context partially define optional relationship attributes.
* Some SABs include _evidence_class_ columns in their edge files, but no values for the _value_, _lowerbound_, _upperbound_, or _unit_ columns. 
* Some edge files with _evidence_class_ columns contain no values.
* Some SABs include _value_, _lowerbound_, or _unit_ columns, but no _evidence_class_ column. This corresponds to an undefined relationship attribute.

| SAB       | evidence_class in edge? | evidence_class in node? | value in edge?     | value in node? | Example            | attribute assignment | attribute          |
|-----------|-------------------------|:------------------------|--------------------|:---------------|:-------------------|:---------------------|:-------------------|
| CLINGEN   | yes                     | no                      | categorical string | none           | Likely_pathogenic  | rel                  | evidence_class     |
| STRING    | yes                     | no                      | integer            | none           | 456                | rel                  | evidence_class     |
| GTEXCOEXP | yes                     | no                      | integer            | none           | 6                  | rel                  | evidence_class     |
| IDGP      | yes                     | no                      | categorical string | none           | lc50               | rel                  | evidence_class     |
| LINCS     | yes                     | no                      | float              | none           | 0.00375706         | rel                  | evidence_class     |
| MOTRPAC   | no                      | no                      | no                 | float          | 0.0463164499754571 | coderel              | **evinence_class** |
| HMAZ      | yes                     | no                      | categorical string | none           | l2                 | rel                  | evidence_class     |
| OTG       | yes                     | no                      | numeric            | none           | 2.00E-12           | rel                  | evidence_class     |

# New attributes
The current ETL only recognizes the "evidence_class" attribute identifier. 
Adding a new attribute type would require enhancements:
* JKG JSON schema
* to the ETL to recognize attribute columns during streaming of the JKG JSON
* to the ETL to write attribte sets during writes to the JKG JSON


