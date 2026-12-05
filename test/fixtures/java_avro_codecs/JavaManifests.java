// Commit pre-written Parquet data files to an Iceberg table through the Java
// REST catalog (Apache Iceberg 1.12.0), so that every manifest and manifest
// list is written by Java Iceberg's own Avro writer.
//
// Usage:
//   java -cp "$HOME/local/iceberg/lib/*" JavaManifests.java \
//        NAMESPACE TABLE DATA_DIR N_FIRST N_SINGLES [KEY=VALUE ...]
//
// DATA_DIR holds f00000.parquet ... and files.tsv (from gen_data.py):
//   name  size  rows  id:col  name:col  amount:col
// where col = column_size:value_count:null_count:lower:upper.
// The first commit appends N_FIRST files in one FastAppend (one manifest with
// many entries); then N_SINGLES commits append one file each (one new manifest
// per commit, so the final manifest list holds 1 + N_SINGLES entries).
// KEY=VALUE pairs become table properties at creation.
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

public class JavaManifests {
  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.optional(2, "name", Types.StringType.get()),
      Types.NestedField.optional(3, "amount", Types.DoubleType.get()));

  public static void main(String[] args) throws Exception {
    String ns = args[0], tbl = args[1];
    Path dataDir = Path.of(args[2]);
    int nFirst = Integer.parseInt(args[3]), nSingles = Integer.parseInt(args[4]);
    Map<String, String> props = new HashMap<>();
    props.put("format-version", "2");
    for (int i = 5; i < args.length; i++) {
      String[] kv = args[i].split("=", 2);
      props.put(kv[0], kv[1]);
    }

    Map<String, String> env = System.getenv();
    Map<String, String> cat = new HashMap<>();
    cat.put("uri", "http://127.0.0.1:8181");
    cat.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
    cat.put("s3.endpoint", env.get("PGC_S3_INTEGRATION_ENDPOINT"));
    cat.put("s3.path-style-access", "true");
    cat.put("s3.access-key-id", env.get("PGC_S3_INTEGRATION_KEY"));
    cat.put("s3.secret-access-key", env.get("PGC_S3_INTEGRATION_SECRET"));
    cat.put("client.region", env.get("PGC_S3_INTEGRATION_REGION"));
    RESTCatalog catalog = new RESTCatalog();
    catalog.initialize("rest", cat);

    Namespace namespace = Namespace.of(ns);
    if (!catalog.namespaceExists(namespace)) catalog.createNamespace(namespace);
    TableIdentifier id = TableIdentifier.of(namespace, tbl);
    if (catalog.tableExists(id)) catalog.dropTable(id, true);
    Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props);
    System.out.println("created " + id + " at " + table.location() + " props " + table.properties());

    List<String> lines = Files.readAllLines(dataDir.resolve("files.tsv"));
    if (lines.size() < nFirst + nSingles)
      throw new IllegalArgumentException("only " + lines.size() + " data files");

    AppendFiles first = table.newFastAppend();
    for (int i = 0; i < nFirst; i++) first.appendFile(upload(table, dataDir, lines.get(i)));
    first.commit();
    System.out.println("commit 1: " + nFirst + " files");
    for (int i = 0; i < nSingles; i++) {
      table.newFastAppend().appendFile(upload(table, dataDir, lines.get(nFirst + i))).commit();
      if ((i + 1) % 100 == 0) System.out.println("single commits: " + (i + 1));
    }
    table.refresh();
    System.out.println("snapshot " + table.currentSnapshot().snapshotId()
        + " manifest-list " + table.currentSnapshot().manifestListLocation());
    System.out.println("metadata " + ((org.apache.iceberg.HasTableOperations) table)
        .operations().current().metadataFileLocation());
    catalog.close();
  }

  static DataFile upload(Table table, Path dataDir, String line) throws IOException {
    String[] f = line.split("\t");
    byte[] bytes = Files.readAllBytes(dataDir.resolve(f[0]));
    long size = Long.parseLong(f[1]), rows = Long.parseLong(f[2]);
    if (bytes.length != size) throw new IllegalStateException("size mismatch " + f[0]);
    String path = table.location() + "/data/" + f[0];
    OutputFile of = table.io().newOutputFile(path);
    try (PositionOutputStream os = of.createOrOverwrite()) {
      os.write(bytes);
    }
    Map<Integer, Long> sizes = new HashMap<>(), values = new HashMap<>(), nulls = new HashMap<>();
    Map<Integer, ByteBuffer> lower = new HashMap<>(), upper = new HashMap<>();
    for (int c = 0; c < 3; c++) {
      int fid = c + 1;
      String[] m = f[3 + c].split(":", 5);
      sizes.put(fid, Long.parseLong(m[0]));
      values.put(fid, Long.parseLong(m[1]));
      nulls.put(fid, Long.parseLong(m[2]));
      Type t = SCHEMA.findType(fid);
      lower.put(fid, Conversions.toByteBuffer(t, parse(t, m[3])));
      upper.put(fid, Conversions.toByteBuffer(t, parse(t, m[4])));
    }
    Map<Integer, Long> nans = new HashMap<>();
    nans.put(3, 0L);
    return DataFiles.builder(table.spec())
        .withPath(path)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(size)
        .withRecordCount(rows)
        .withMetrics(new Metrics(rows, sizes, values, nulls, nans, lower, upper))
        .build();
  }

  static Object parse(Type t, String s) {
    switch (t.typeId()) {
      case LONG: return Long.parseLong(s);
      case DOUBLE: return Double.parseDouble(s);
      case STRING: return s;
      default: throw new IllegalArgumentException(t.toString());
    }
  }
}
