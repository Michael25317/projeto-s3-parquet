package org.example.parquet;

import java.time.Instant;
import java.time.LocalDate;

public record Event(
        long id,
        String user,
        double amount,
        Instant eventTime,
        LocalDate date,   // coluna de partição (no caminho)
        String country    // coluna de partição (no caminho)
) {}