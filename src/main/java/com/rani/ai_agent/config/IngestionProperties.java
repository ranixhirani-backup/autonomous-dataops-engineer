package com.rani.ai_agent.config;

import java.nio.file.Path;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Externalized configuration for streaming dataset ingestion.
 */
@ConfigurationProperties(prefix = "app.ingestion")
public class IngestionProperties {

    private Path datasetPath = Path.of("data/raw/online_retail_II.xlsx");
    private int batchSize = 1000;
    private List<String> worksheets = List.of("Year 2009-2010", "Year 2010-2011");

    public Path getDatasetPath() {
        return datasetPath;
    }

    public void setDatasetPath(Path datasetPath) {
        this.datasetPath = datasetPath;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public List<String> getWorksheets() {
        return worksheets;
    }

    public void setWorksheets(List<String> worksheets) {
        this.worksheets = worksheets;
    }
}
