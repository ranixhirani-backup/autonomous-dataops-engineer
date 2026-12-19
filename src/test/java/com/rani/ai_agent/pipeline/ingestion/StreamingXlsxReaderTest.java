package com.rani.ai_agent.pipeline.ingestion;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamingXlsxReaderTest {

    private static final List<String> WORKSHEETS = List.of("Year 2009-2010", "Year 2010-2011");

    private final StreamingXlsxReader reader = new StreamingXlsxReader();

    @Test
    void streamsBothWorksheetsPreservesValuesAndFlagsMalformedRows(@TempDir Path tempDir) throws Exception {
        Path workbookPath = tempDir.resolve("sample_retail.xlsx");
        createSampleWorkbook(workbookPath);

        List<ParsedRawRow> rows = new ArrayList<>();
        reader.readWorksheets(workbookPath, WORKSHEETS, rows::add);

        assertThat(rows).hasSize(3);

        ParsedRawRow first = rows.get(0);
        assertThat(first.sheetName()).isEqualTo("Year 2009-2010");
        assertThat(first.sourceRowNumber()).isEqualTo(2L);
        assertThat(first.invoice()).isEqualTo("489434");
        assertThat(first.stockCode()).isEqualTo("85048");
        assertThat(first.description()).isEqualTo("15CM CHRISTMAS GLASS BALL 20 LIGHTS");
        assertThat(first.quantity()).isEqualTo("12");
        assertThat(first.invoiceDate()).isEqualTo("2009-12-01 07:45:00");
        assertThat(first.price()).isEqualTo("6.95");
        assertThat(first.customerId()).isEqualTo("13085");
        assertThat(first.country()).isEqualTo("United Kingdom");
        assertThat(first.parseError()).isNull();

        ParsedRawRow sparseRow = rows.get(1);
        assertThat(sparseRow.sheetName()).isEqualTo("Year 2009-2010");
        assertThat(sparseRow.sourceRowNumber()).isEqualTo(3L);
        assertThat(sparseRow.customerId()).isNull();
        assertThat(sparseRow.country()).isEqualTo("France");
        assertThat(sparseRow.parseError()).isNull();

        ParsedRawRow malformedRow = rows.get(2);
        assertThat(malformedRow.sheetName()).isEqualTo("Year 2010-2011");
        assertThat(malformedRow.sourceRowNumber()).isEqualTo(2L);
        assertThat(malformedRow.invoice()).isEqualTo("536365");
        assertThat(malformedRow.stockCode()).isNull();
        assertThat(malformedRow.parseError())
                .contains("Unexpected extra column(s)")
                .contains("StockCode is blank");
    }

    @Test
    void throwsWhenConfiguredWorksheetIsMissing(@TempDir Path tempDir) throws Exception {
        Path workbookPath = tempDir.resolve("missing_sheet.xlsx");
        try (XSSFWorkbook workbook = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbookPath)) {
            Sheet sheet = workbook.createSheet("Year 2009-2010");
            writeHeader(sheet);
            workbook.write(out);
        }

        assertThatThrownBy(() -> reader.readWorksheets(workbookPath, WORKSHEETS, row -> { }))
                .isInstanceOf(IngestionException.class)
                .hasMessageContaining("Year 2010-2011");
    }

    @Test
    void throwsWhenFileDoesNotExist(@TempDir Path tempDir) {
        Path missing = tempDir.resolve("does_not_exist.xlsx");

        assertThatThrownBy(() -> reader.readWorksheets(missing, WORKSHEETS, row -> { }))
                .isInstanceOf(IngestionException.class)
                .hasMessageContaining("does not exist");
    }

    private static void createSampleWorkbook(Path path) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(path)) {
            Sheet sheet1 = workbook.createSheet("Year 2009-2010");
            writeHeader(sheet1);

            Row row1 = sheet1.createRow(1);
            row1.createCell(0).setCellValue("489434");
            row1.createCell(1).setCellValue("85048");
            row1.createCell(2).setCellValue("15CM CHRISTMAS GLASS BALL 20 LIGHTS");
            row1.createCell(3).setCellValue(12);
            row1.createCell(4).setCellValue("2009-12-01 07:45:00");
            row1.createCell(5).setCellValue(6.95);
            row1.createCell(6).setCellValue(13085);
            row1.createCell(7).setCellValue("United Kingdom");

            Row row2 = sheet1.createRow(2);
            row2.createCell(0).setCellValue("489435");
            row2.createCell(1).setCellValue("22350");
            row2.createCell(2).setCellValue("CAT BOWL");
            row2.createCell(3).setCellValue(12);
            row2.createCell(4).setCellValue("2009-12-01 07:46:00");
            row2.createCell(5).setCellValue(2.55);
            // col 6 (Customer ID) intentionally left blank/sparse
            row2.createCell(7).setCellValue("France");

            Sheet sheet2 = workbook.createSheet("Year 2010-2011");
            writeHeader(sheet2);

            Row badRow = sheet2.createRow(1);
            badRow.createCell(0).setCellValue("536365");
            // col 1 (StockCode) intentionally missing
            badRow.createCell(2).setCellValue("WHITE HANGING HEART");
            badRow.createCell(3).setCellValue(6);
            badRow.createCell(4).setCellValue("2010-12-01 08:26:00");
            badRow.createCell(5).setCellValue(2.55);
            badRow.createCell(6).setCellValue(17850);
            badRow.createCell(7).setCellValue("United Kingdom");
            badRow.createCell(8).setCellValue("EXTRA_UNEXPECTED_CELL");

            workbook.write(out);
        }
    }

    private static void writeHeader(Sheet sheet) {
        Row header = sheet.createRow(0);
        header.createCell(0).setCellValue("Invoice");
        header.createCell(1).setCellValue("StockCode");
        header.createCell(2).setCellValue("Description");
        header.createCell(3).setCellValue("Quantity");
        header.createCell(4).setCellValue("InvoiceDate");
        header.createCell(5).setCellValue("Price");
        header.createCell(6).setCellValue("Customer ID");
        header.createCell(7).setCellValue("Country");
    }
}
