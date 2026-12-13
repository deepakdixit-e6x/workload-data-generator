import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.*;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.types.Types;

/**
 * Opens a generated warehouse through Iceberg's JdbcCatalog (SQLite) and prints one line per table:
 * TABLE <namespace>.<name> <json>, with row count, non-null count per column, sums of integer and
 * decimal columns, the partition spec and the snapshot id. Args: warehouse dir, catalog name, file.
 */
public class JdbcCheck {
  public static void main(String[] a) throws Exception {
    String wh = a[0];
    JdbcCatalog cat = new JdbcCatalog();
    cat.setConf(new org.apache.hadoop.conf.Configuration());
    cat.initialize(a[1], Map.of(CatalogProperties.URI, "jdbc:sqlite:" + wh + "/" + a[2],
        CatalogProperties.WAREHOUSE_LOCATION, wh, "jdbc.schema-version", "V1"));
    walk(cat, Namespace.empty());
  }

  /** Visits namespaces depth first (listNamespaces returns one level), printing those with tables. */
  static void walk(JdbcCatalog cat, Namespace parent) throws Exception {
    List<Namespace> nss = new ArrayList<>(cat.listNamespaces(parent));
    nss.sort(Comparator.comparing(Namespace::toString));
    for (Namespace ns : nss) {
      List<TableIdentifier> ids = new ArrayList<>(cat.listTables(ns));
      ids.sort(Comparator.comparing(TableIdentifier::toString));
      if (!ids.isEmpty())
        System.out.println("NAMESPACE " + ns + " " + new TreeMap<>(cat.loadNamespaceMetadata(ns)));
      for (TableIdentifier id : ids) System.out.println("TABLE " + id + " " + summary(cat.loadTable(id)));
      walk(cat, ns);
    }
  }

  static String summary(Table t) throws Exception {
    List<Types.NestedField> cols = t.schema().columns();
    long rows = 0;
    Map<String, Long> nonnull = new TreeMap<>();
    Map<String, String> sums = new TreeMap<>();
    Map<String, BigInteger> ints = new HashMap<>();
    Map<String, BigDecimal> decs = new HashMap<>();
    for (Types.NestedField c : cols) nonnull.put(c.name(), 0L);
    try (CloseableIterable<org.apache.iceberg.data.Record> it = IcebergGenerics.read(t).build()) {
      for (org.apache.iceberg.data.Record r : it) {
        rows++;
        for (int i = 0; i < cols.size(); i++) {
          Object v = r.get(i);
          String n = cols.get(i).name();
          if (v == null) continue;
          nonnull.merge(n, 1L, Long::sum);
          if (v instanceof Integer || v instanceof Long)
            ints.merge(n, BigInteger.valueOf(((Number) v).longValue()), BigInteger::add);
          else if (v instanceof BigDecimal d) decs.merge(n, d, BigDecimal::add);
        }
      }
    }
    ints.forEach((k, v) -> sums.put(k, v.toString()));
    decs.forEach((k, v) -> sums.put(k, v.toPlainString()));
    StringBuilder sb = new StringBuilder("{\"rows\":").append(rows).append(",\"nonnull\":{");
    int k = 0;
    for (var e : nonnull.entrySet()) sb.append(k++ > 0 ? "," : "").append(q(e.getKey())).append(':').append(e.getValue());
    sb.append("},\"sums\":{");
    k = 0;
    for (var e : sums.entrySet()) sb.append(k++ > 0 ? "," : "").append(q(e.getKey())).append(':').append(q(e.getValue()));
    List<String> spec = new ArrayList<>();
    t.spec().fields().forEach(f -> spec.add(t.schema().findColumnName(f.sourceId()) + ":" + f.transform()));
    sb.append("},\"partition\":[");
    k = 0;
    for (String s : spec) sb.append(k++ > 0 ? "," : "").append(q(s));
    return sb.append("],\"snapshot\":\"").append(t.currentSnapshot().snapshotId()).append("\"}").toString();
  }

  static String q(String s) {
    return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }
}
