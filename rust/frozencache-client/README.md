# frozencache-client

Rust client for [FrozenCache](https://github.com/usinesoft/FrozenCache), a feed-and-read cache server. Data is
fed into a *collection* as an immutable, versioned snapshot; once fed, a version is read concurrently by many
clients and never changes. Feeding a new version atomically replaces the previous one for subsequent reads.

Wire-compatible with the .NET server and the .NET client
([FrozenCache.Client](https://www.nuget.org/packages/FrozenCache.Client)): the same servers, collections and
versions, so a collection can be fed by one client and read by the other. Use the same version of the client and
the server.

- `Aggregator` works with one server or several replicas of the same data: feeds go to every connected replica as
  one new version, reads are spread across the replicas that have the latest version and move to another one when
  a replica fails, each server has a connection pool and a watchdog that reconnects it, and an optional local LRU
  cache answers repeated primary-key lookups.
- `Connector` is a single connection, for tools and admin tasks.
- Async, on [Tokio](https://tokio.rs). TLS through rustls, with certificates checked against the operating
  system's trust store; no C toolchain needed.

## Usage

```toml
[dependencies]
frozencache-client = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust,no_run
use frozencache_client::{Aggregator, AggregatorOptions, CacheObject};

struct Product {
    id: i64,
    category: i64,
    name: String,
}

// how a type is stored: its bytes, and its keys (primary key first, then the secondary keys in declaration order)
impl CacheObject for Product {
    fn keys(&self) -> Vec<i64> {
        vec![self.id, self.category]
    }

    fn to_bytes(&self) -> Vec<u8> {
        // any serialization: MessagePack, JSON, bincode...
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.id.to_le_bytes());
        bytes.extend_from_slice(&self.category.to_le_bytes());
        bytes.extend_from_slice(self.name.as_bytes());
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Product {
            id: i64::from_le_bytes(bytes.get(0..8).ok_or("too short")?.try_into()?),
            category: i64::from_le_bytes(bytes.get(8..16).ok_or("too short")?.try_into()?),
            name: String::from_utf8(bytes[16..].to_vec())?,
        })
    }
}

#[tokio::main]
async fn main() -> frozencache_client::Result<()> {
    let servers = [("cache-01", 5123), ("cache-02", 5123)];
    let cluster = Aggregator::connect(&servers, AggregatorOptions::default()).await?;

    // primary key "id", then the secondary indexes; nothing changes if it already exists with the same keys
    cluster.declare_collection("products", "id", &["category"]).await?;

    // a new version on every replica, named after the current UTC time
    let products = (0..1000).map(|i| Product { id: i, category: i % 10, name: format!("product {i}") });
    let version = cluster.feed_collection("products", products).await?;
    println!("fed version {version}");

    let some: Vec<Product> = cluster.query_by_primary_key("products", &[1, 2, 3]).await?;
    let in_category: Vec<Product> = cluster.query_by_secondary_key("products", "category", 7).await?;
    println!("{} found, {} in category 7", some.len(), in_category.len());

    // repeated single-key lookups from memory, up to 100,000 keys; cleared by each new version
    cluster.configure_local_cache("products", 100_000);
    Ok(())
}
```

## Documentation

The [API documentation](https://docs.rs/frozencache-client) covers every type. The
[Rust client's README](https://github.com/usinesoft/FrozenCache/blob/main/rust/README.md) explains how the
`Aggregator` behaves and where it differs from the .NET one; the
[project's README](https://github.com/usinesoft/FrozenCache) covers running the server, versions and consistency.

## License

MIT
