# Day Log — December 22, 2026, 5:41 PM

## Journey of learning data engineering: the Gold layer, surrogate keys, and Power BI

So continuing my ELT project in a medallion architecture — with the full pipeline, MinIO storage, and all the code on my GitHub — today I faced the problem of what to do in the Gold layer.

### What I learned

I searched and asked AI, and I understood that Gold has to be ready for business KPIs, readable, and not a developer-specialized schema. It needs a data model or schema to rely on for analysis.

There are three common schemas: **star**, **snowflake**, and **galaxy**. Each one has its own unique properties, and they can be hybrid or edited. After understanding dimensions and facts and analyzing my data, I knew it is not a full star schema — it is semi on it, with one table in the middle being neither a pure fact nor a dimension.

I moved on to starting the Gold layer because it is ready for querying and has the data creation timestamps, but I felt I am not seeing the Gold data or I do not have a full view of it. So I asked AI, and it told me to have a local **DuckDB** database for fast queries and simple, fast insights.

### What went wrong

The real problem with the fast ingest of joins and links made me think — and at first it felt like a disaster. I realized the `user0table` does not have IDs, which means no joins, no dims, no facts. I tried getting the user IDs from the other tables, but they outnumbered the `post_user_count`, which made me feel desperate at first. Then I said it is a practice project, so I have to be creative in my thinking.

I could get unique IDs according to the number of `user_table` rows and use them, and drop the rows that have no ID. It is not the most efficient way, but it is the most reliable for now. It can be called a **surrogate key**, although it is not the best long-term use of one.

> Sometimes you do not need the perfect textbook design on the first try — you need a solution that lets you keep building and understand the tradeoff.

### What I built today

- Wrote the **dims** and **facts** for the Gold layer.
- Uploaded them to the Gold layer and wrote the Gold pipeline.
- After writing this entry, I opened **Power BI Desktop** and registered the Gold data (`fact_posts`, `dim_users`, `dim_friends`, and `fact_reactions`) so I could see the tables and model view. That part happened after finishing the note — building the dashboard is the next step.

### Clearing up misconceptions

- I used to think the Gold layer is mainly about how developers want to store data, but actually it is shaped around **business KPIs and analysis**.
- I thought Gold had to be a clean textbook star schema, but mine ended up semi-star because of how my tables actually relate.
- I also learned the difference between making up quick row-based IDs to unblock a practice project and having a clean surrogate-key strategy.

### Next steps

- [ ] Build the dashboard in Power BI Desktop.

*Technical note for later: row-position IDs are fine to unblock a learning project, but stable surrogate keys in production should come from a consistent mapping (not row order/count), so IDs do not change when new rows arrive.*
