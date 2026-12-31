import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.MessageType;

/**
 * Block-B2 assembler: merges multiple single-codec Block-A Parquet files into a single
 * Parquet file whose row groups preserve their original per-block compression codecs via
 * ParquetFileWriter.appendRowGroups(...).
 */
public class ParquetRowGroupMerger {
    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Usage: ParquetRowGroupMerger <output.parquet> <in1.parquet> [in2.parquet ...]");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Path outPath = new Path(args[0]);

        MessageType schema = null;
        Map<String, String> keyValueMeta = new HashMap<>();

        Path firstIn = new Path(args[1]);
        try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(firstIn, conf))) {
            ParquetMetadata footer = reader.getFooter();
            schema = footer.getFileMetaData().getSchema();
            if (footer.getFileMetaData().getKeyValueMetaData() != null) {
                keyValueMeta.putAll(footer.getFileMetaData().getKeyValueMetaData());
            }
        }

        ParquetFileWriter writer = new ParquetFileWriter(
                conf, schema, outPath, ParquetFileWriter.Mode.OVERWRITE);
        writer.start();

        for (int i = 1; i < args.length; i++) {
            Path inPath = new Path(args[i]);
            try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(inPath, conf))) {
                List<BlockMetaData> rowGroups = reader.getRowGroups();
                FileSystem fs = inPath.getFileSystem(conf);
                try (FSDataInputStream inStream = fs.open(inPath)) {
                    writer.appendRowGroups(inStream, rowGroups, false);
                }
            }
        }

        writer.end(keyValueMeta);
        System.out.println("Merged " + (args.length - 1) + " files into " + args[0]);
    }
}
