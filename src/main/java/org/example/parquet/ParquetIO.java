package org.example.parquet;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;

import java.io.File;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

public class ParquetIO {

    /** Schema Avro com campos opcionais (permite nulls) */
    public static final String AVRO_SCHEMA_JSON = """
        {
          "type": "record",
          "name": "Event",
          "namespace": "dev.demo",
          "fields": [
            {"name":"id","type":"long"},
            {"name":"user","type":["null","string"], "default": null},
            {"name":"amount","type":["null","double"], "default": null},
            {"name":"event_time","type":["null",{"type":"long","logicalType":"timestamp-millis"}], "default": null}
          ]
        }
        """;

    private static final Schema SCHEMA = new Schema.Parser().parse(AVRO_SCHEMA_JSON);
    private static final Configuration HADOOP_CONF = new Configuration(false);

    /** Escreve apenas as colunas de dado (não grava as colunas de partição no Parquet) */
    public static void writeEventsToParquetFile(List<Event> events, File out) throws IOException {

        try (ParquetWriter<GenericRecord> w = AvroParquetWriter.<GenericRecord>builder(new Path(out.toURI()))
                                                               .withSchema(SCHEMA)
                                                               .withConf(HADOOP_CONF)
                                                               .withCompressionCodec(CompressionCodecName.SNAPPY)
                                                               .withPageSize(128 * 1024)
                                                               .withRowGroupSize(128 * 1024 * 1024)
                                                               .build()) {
            for (Event e : events) {
                GenericRecord rec = new GenericData.Record(SCHEMA);
                rec.put("id", e.id());
                rec.put("user", e.user());
                rec.put("amount", e.amount());
                rec.put("event_time", e.eventTime() == null ? null : e.eventTime().toEpochMilli());
                w.write(rec);
            }
        }
    }

    /** Lê um Parquet local e reconstrói Event (com date/country fornecidos) */
    public static List<Event> readEventsFromParquetFile(File file, LocalDate date, String country) throws IOException {

        List<Event> out = new ArrayList<>();

        try (ParquetReader<GenericRecord> r = AvroParquetReader.<GenericRecord>builder(new Path(file.toURI()))
                                                               .withConf(HADOOP_CONF).build()) {
            GenericRecord rec;

            while ((rec = r.read()) != null) {

                Long id = asLong(rec.get("id"));
                String user = asString(rec.get("user"));
                Double amount = asDouble(rec.get("amount"));
                Long ts = asLong(rec.get("event_time"));

                Instant eventTime = ts == null ? null : Instant.ofEpochMilli(ts);
                out.add(new Event(id, user, amount, eventTime, date, country));
            }
        }

        return out;
    }

    private static String asString(Object value) {
        return value != null ? value.toString() : null;
    }

    private static Long asLong(Object value) {
        return value != null ? ((Number) value).longValue() : null;
    }

    private static Double asDouble(Object value) {
        return value != null ? ((Number) value).doubleValue() : null;
    }

}