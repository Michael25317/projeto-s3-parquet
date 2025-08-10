package org.example.parquet;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;

import java.io.File;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Escreve um arquivo Parquet por combinação de partições (date, country).
 * Por padrão NÃO grava as colunas de partição dentro do arquivo (economiza bytes).
 */
public class ParquetPartitionedWriter {

    private static final String AVRO_SCHEMA_JSON = """
        {
          "type": "record",
          "name": "Event",
          "namespace": "dev.demo",
          "fields": [
            {"name":"id","type":"long"},
            {"name":"user","type":"string"},
            {"name":"amount","type":"double"},
            {"name":"event_time","type":{"type":"long","logicalType":"timestamp-millis"}}
          ]
        }
        """;



    public record PartitionKey(LocalDate date, String country) {
        public String toS3Prefix() {
            return "date=%s/country=%s/".formatted(date, country);
        }
    }

    private final Schema schema;
    private final Configuration conf;

    public ParquetPartitionedWriter() {
        this.schema = new Schema.Parser().parse(AVRO_SCHEMA_JSON);
        this.conf = new Configuration(false);
    }

    public Map<PartitionKey, File> writePartitionedToTempFiles(List<Event> events) throws IOException {
        // agrupa por partição
        Map<PartitionKey, List<Event>> groups = events.stream().collect(
                Collectors.groupingBy(e -> new PartitionKey(e.date(), e.country())));

        Map<PartitionKey, File> out = new LinkedHashMap<>();
        for (Map.Entry<PartitionKey, List<Event>> entry : groups.entrySet()) {
            PartitionKey pk = entry.getKey();
            List<Event> group = entry.getValue();

            File tmp = File.createTempFile("events-" + pk.date() + "-" + pk.country() + "-", ".snappy.parquet");
            writeGroup(group, tmp);
            out.put(pk, tmp);
        }
        return out;
    }

    private void writeGroup(List<Event> group, File outFile) throws IOException {
        try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(new Path(outFile.toURI()))
                                                                    .withSchema(schema)
                                                                    .withConf(conf)
                                                                    .withCompressionCodec(CompressionCodecName.SNAPPY)
                                                                    .withPageSize(128 * 1024)
                                                                    .withRowGroupSize(128 * 1024 * 1024)
                                                                    .build()) {

            for (Event e : group) {
                GenericRecord rec = new GenericData.Record(schema);
                rec.put("id", e.id());
                rec.put("user", e.user());
                rec.put("amount", e.amount());
                rec.put("event_time", e.eventTime().toEpochMilli());
                writer.write(rec);
            }
        }
    }

}
