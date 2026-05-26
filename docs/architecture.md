# Architecture

## Data flow

```mermaid
graph LR
    subgraph Sources["DBFS /FileStore/"]
        SRC1["Customer.xlsx<br/>794 rows"]
        SRC2["Orders.json<br/>9,994 rows"]
        SRC3["Products.csv<br/>1,851 rows"]
    end

    subgraph Bronze["Bronze - raw landing"]
        B1["bronze_customers"]
        B2["bronze_orders"]
        B3["bronze_products"]
    end

    subgraph Silver["Silver - cleaned + enriched"]
        S1["silver_customers"]
        S2["silver_products"]
        S3["silver_orders_enriched"]
    end

    subgraph Gold["Gold - aggregates"]
        G1["gold_profit_aggregate"]
    end

    subgraph SQL["SQL outputs"]
        Q1["Profit by Year"]
        Q2["Profit by Year + Category"]
        Q3["Profit by Customer"]
        Q4["Profit by Customer + Year"]
    end

    SRC1 --> B1 --> S1
    SRC2 --> B2 --> S3
    SRC3 --> B3 --> S2
    S1 --> S3
    S2 --> S3
    S3 --> G1
    G1 --> Q1
    G1 --> Q2
    G1 --> Q3
    G1 --> Q4

    style B1 fill:#1e293b,stroke:#3b82f6,color:#e2e8f0
    style B2 fill:#1e293b,stroke:#3b82f6,color:#e2e8f0
    style B3 fill:#1e293b,stroke:#3b82f6,color:#e2e8f0
    style S1 fill:#1e293b,stroke:#22c55e,color:#e2e8f0
    style S2 fill:#1e293b,stroke:#22c55e,color:#e2e8f0
    style S3 fill:#1e293b,stroke:#22c55e,color:#e2e8f0
    style G1 fill:#1e293b,stroke:#f59e0b,color:#e2e8f0
```

## ER diagram (silver/gold)

```mermaid
erDiagram
    silver_customers ||--o{ silver_orders_enriched : "customer_id"
    silver_products  ||--o{ silver_orders_enriched : "product_id"
    silver_orders_enriched ||--o{ gold_profit_aggregate : "agg by year+cat+sub+customer"

    silver_customers {
        string customer_id PK
        string customer_name
        string country
        string segment
        string region
    }
    silver_products {
        string product_id PK
        string category
        string sub_category
        string product_name
        decimal price_per_product
    }
    silver_orders_enriched {
        int row_id PK
        string order_id
        date order_date
        date ship_date
        string customer_id FK
        string product_id FK
        decimal profit
        string customer_name
        string country
        string category
        string sub_category
        int order_year
    }
    gold_profit_aggregate {
        int order_year
        string category
        string sub_category
        string customer_id
        string customer_name
        decimal total_profit
    }
```
