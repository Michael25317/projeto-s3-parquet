package org.example.S3;

import org.example.parquet.Event;
import org.example.parquet.ParquetIO;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class UpsertService {

    private final S3Storage s3;
    private final String bucket;
    private final String datasetPrefix;

    public UpsertService(S3Storage s3, String bucket, String datasetPrefix) {
        this.s3 = s3;
        this.bucket = bucket;
        this.datasetPrefix = datasetPrefix.endsWith("/") ? datasetPrefix : datasetPrefix + "/";
    }

    private String partitionPrefix(LocalDate date, String country) {
        return "date=%s/country=%s/".formatted(date, country);
    }

    private String finalKey(LocalDate date, String country) {
        return datasetPrefix + partitionPrefix(date, country) + "data.snappy.parquet";
    }

    /** Faz UPSERT por id dentro da partição (lê existente, mescla, escreve e sobrescreve) */
    public void upsertBatch(List<Event> batch) throws IOException {

        if (batch == null || batch.isEmpty()) {
            return;
        }

        // Agrupa por partição (ordem de chegada preservada com LinkedHashMap)
        Map<String, List<Event>> byPartition = batch.stream()
                                                    .collect(Collectors.groupingBy(
                                                            e -> partitionPrefix(e.date(), e.country()),
                                                            LinkedHashMap::new,
                                                            Collectors.toList()
                                                    ));

        // Processa partição a partição
        for (Map.Entry<String, List<Event>> entry : byPartition.entrySet()) {
            final String partPrefix = entry.getKey();
            final List<Event> incoming = entry.getValue();

            //  groupingBy garante lista com >=1 elemento
            final Event sample = incoming.get(0);
            final String key = finalKey(sample.date(), sample.country());

            // Carrega existente da partição (se houver)
            final List<Event> base;
            if (s3.exists(bucket, key)) {
                File current = s3.downloadToTemp(bucket, key);
                base = ParquetIO.readEventsFromParquetFile(current, sample.date(), sample.country());
            } else {
                base = Collections.emptyList();
            }

            //Merge por id (último vence) preservando ordem de inserção
            Map<Long, Event> merged = Stream
                    .concat(base.stream(), incoming.stream())
                    .collect(Collectors.toMap(
                            Event::id,
                            Function.identity(),
                            (first, second) -> second,         // último vence
                            LinkedHashMap::new                 // estável
                    ));

            //  Escreve arquivo novo e sobrescreve no S3
            Path tmpDir = Files.createTempDirectory("parquet-");
            Path outPath = tmpDir.resolve("merged-" + UUID.randomUUID() + ".snappy.parquet");
            File out = outPath.toFile();

            try {
                // escreve apenas os registros mesclados da partição
                ParquetIO.writeEventsToParquetFile(new ArrayList<>(merged.values()), out);

                // sobrescreve key final desta partição
                s3.upload(bucket, key, out, "application/octet-stream");
                System.out.printf("Partição %s upsert concluído (registros: %d)%n", partPrefix, merged.size());
            } finally {
                try { Files.deleteIfExists(outPath); } catch (Exception ignore) {}
                try { Files.deleteIfExists(tmpDir); } catch (Exception ignore) {}
            }
        }
    }

}
