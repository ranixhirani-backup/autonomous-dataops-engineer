package com.rani.ai_agent.pipeline.ingestion;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import org.apache.poi.openxml4j.exceptions.OpenXML4JException;
import org.apache.poi.openxml4j.opc.OPCPackage;
import org.apache.poi.openxml4j.opc.PackageAccess;
import org.apache.poi.ss.usermodel.Comment;
import org.apache.poi.ss.usermodel.DataFormatter;
import org.apache.poi.ss.util.CellReference;
import org.apache.poi.util.XMLHelper;
import org.apache.poi.xssf.eventusermodel.ReadOnlySharedStringsTable;
import org.apache.poi.xssf.eventusermodel.XSSFReader;
import org.apache.poi.xssf.eventusermodel.XSSFSheetXMLHandler;
import org.apache.poi.xssf.model.StylesTable;
import org.springframework.stereotype.Component;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.XMLReader;

/**
 * Streaming XLSX reader built on Apache POI's event/SAX API ({@link XSSFReader} and {@link XSSFSheetXMLHandler}).
 *
 * <p>Rows are streamed one-by-one to a {@link Consumer} without loading entire worksheets into memory.
 */
@Component
public class StreamingXlsxReader {

    private static final List<String> REQUIRED_HEADERS = List.of(
            "invoice",
            "stockcode",
            "description",
            "quantity",
            "invoicedate",
            "price",
            "customer id",
            "country"
    );

    /**
     * Streams the requested worksheets from {@code xlsxPath} in workbook order, invoking {@code rowConsumer}
     * for every non-header data row.
     */
    public void readWorksheets(Path xlsxPath, List<String> worksheetNames, Consumer<ParsedRawRow> rowConsumer) {
        if (xlsxPath == null || !Files.exists(xlsxPath) || !Files.isRegularFile(xlsxPath)) {
            throw new IngestionException("Dataset file does not exist or is not a regular file: " + xlsxPath);
        }
        if (worksheetNames == null || worksheetNames.isEmpty()) {
            throw new IngestionException("At least one worksheet name must be configured for ingestion.");
        }

        Set<String> targetSheets = new HashSet<>(worksheetNames);
        Set<String> processedSheets = new HashSet<>();

        try (OPCPackage opcPackage = OPCPackage.open(xlsxPath.toFile(), PackageAccess.READ)) {
            ReadOnlySharedStringsTable sharedStrings = new ReadOnlySharedStringsTable(opcPackage);
            XSSFReader xssfReader = new XSSFReader(opcPackage);
            StylesTable stylesTable = xssfReader.getStylesTable();
            XSSFReader.SheetIterator sheetIterator = (XSSFReader.SheetIterator) xssfReader.getSheetsData();

            while (sheetIterator.hasNext()) {
                try (InputStream sheetStream = sheetIterator.next()) {
                    String sheetName = sheetIterator.getSheetName();
                    if (!targetSheets.contains(sheetName)) {
                        continue;
                    }
                    parseSheet(sheetName, sheetStream, stylesTable, sharedStrings, rowConsumer);
                    processedSheets.add(sheetName);
                }
            }
        } catch (IngestionException ex) {
            throw ex;
        } catch (IOException | OpenXML4JException | SAXException ex) {
            throw new IngestionException("Failed to stream XLSX workbook: " + xlsxPath, ex);
        }

        List<String> missingSheets = worksheetNames.stream()
                .filter(name -> !processedSheets.contains(name))
                .toList();
        if (!missingSheets.isEmpty()) {
            throw new IngestionException("Configured worksheet(s) not found in workbook: " + missingSheets);
        }
    }

    private void parseSheet(
            String sheetName,
            InputStream sheetStream,
            StylesTable stylesTable,
            ReadOnlySharedStringsTable sharedStrings,
            Consumer<ParsedRawRow> rowConsumer
    ) throws IOException, SAXException {
        try {
            XMLReader xmlReader = XMLHelper.newXMLReader();
            DataFormatter formatter = new DataFormatter(Locale.ROOT);
            RetailSheetContentsHandler contentsHandler = new RetailSheetContentsHandler(sheetName, rowConsumer);
            XSSFSheetXMLHandler sheetHandler = new XSSFSheetXMLHandler(
                    stylesTable,
                    sharedStrings,
                    contentsHandler,
                    formatter,
                    false
            );
            xmlReader.setContentHandler(sheetHandler);
            xmlReader.parse(new InputSource(sheetStream));
            contentsHandler.verifyHeaderSeen();
        } catch (javax.xml.parsers.ParserConfigurationException ex) {
            throw new IngestionException("Failed to configure SAX XMLReader for worksheet: " + sheetName, ex);
        }
    }

    private static final class RetailSheetContentsHandler implements XSSFSheetXMLHandler.SheetContentsHandler {

        private final String sheetName;
        private final Consumer<ParsedRawRow> rowConsumer;

        private final Map<Integer, String> currentRowCells = new HashMap<>();
        private final List<String> currentRowErrors = new ArrayList<>();
        private Map<String, Integer> headerColumnIndex = Map.of();
        private boolean headerParsed = false;
        private int currentRowNum = -1;

        private RetailSheetContentsHandler(String sheetName, Consumer<ParsedRawRow> rowConsumer) {
            this.sheetName = sheetName;
            this.rowConsumer = rowConsumer;
        }

        @Override
        public void startRow(int rowNum) {
            currentRowNum = rowNum;
            currentRowCells.clear();
            currentRowErrors.clear();
        }

        @Override
        public void cell(String cellReference, String formattedValue, Comment comment) {
            if (cellReference == null || cellReference.isBlank()) {
                currentRowErrors.add("Missing cell reference for value '" + formattedValue + "'");
                return;
            }
            try {
                int colIndex = new CellReference(cellReference).getCol();
                currentRowCells.put(colIndex, formattedValue);
            } catch (RuntimeException ex) {
                currentRowErrors.add("Invalid cell reference '" + cellReference + "': " + ex.getMessage());
            }
        }

        @Override
        public void endRow(int rowNum) {
            if (currentRowCells.isEmpty() && currentRowErrors.isEmpty()) {
                return;
            }

            long excelRowNumber = currentRowNum + 1L;
            if (!headerParsed && currentRowNum == 0) {
                parseHeaderRow(excelRowNumber);
                return;
            }

            if (!headerParsed) {
                throw new IngestionException(
                        "Worksheet '" + sheetName + "' did not start with expected header row at row 1 (found data at row "
                                + excelRowNumber + ")."
                );
            }

            rowConsumer.accept(buildParsedRow(excelRowNumber));
        }

        void verifyHeaderSeen() {
            if (!headerParsed) {
                throw new IngestionException("Worksheet '" + sheetName + "' is empty or missing header row.");
            }
        }

        private void parseHeaderRow(long excelRowNumber) {
            Map<String, Integer> detected = new LinkedHashMap<>();
            for (Map.Entry<Integer, String> entry : currentRowCells.entrySet()) {
                if (entry.getValue() != null) {
                    detected.put(normalizeHeader(entry.getValue()), entry.getKey());
                }
            }
            List<String> missingHeaders = REQUIRED_HEADERS.stream()
                    .filter(required -> !detected.containsKey(required))
                    .toList();
            if (!missingHeaders.isEmpty()) {
                throw new IngestionException(
                        "Worksheet '" + sheetName + "' row " + excelRowNumber
                                + " is missing required header column(s): " + missingHeaders
                );
            }
            this.headerColumnIndex = Map.copyOf(detected);
            this.headerParsed = true;
        }

        private ParsedRawRow buildParsedRow(long excelRowNumber) {
            String invoice = getByHeader("invoice");
            String stockCode = getByHeader("stockcode");
            String description = getByHeader("description");
            String quantity = getByHeader("quantity");
            String invoiceDate = getByHeader("invoicedate");
            String price = getByHeader("price");
            String customerId = getByHeader("customer id");
            String country = getByHeader("country");

            Set<Integer> knownColumns = Set.copyOf(headerColumnIndex.values());
            List<String> extraColumns = new ArrayList<>();
            for (Map.Entry<Integer, String> entry : currentRowCells.entrySet()) {
                if (!knownColumns.contains(entry.getKey()) && entry.getValue() != null && !entry.getValue().isBlank()) {
                    extraColumns.add("col" + entry.getKey() + "=" + entry.getValue());
                }
            }
            if (!extraColumns.isEmpty()) {
                currentRowErrors.add("Unexpected extra column(s): " + String.join(", ", extraColumns));
            }

            if (isBlank(invoice) && isBlank(stockCode)) {
                currentRowErrors.add("Both Invoice and StockCode are blank");
            } else if (isBlank(invoice)) {
                currentRowErrors.add("Invoice is blank");
            } else if (isBlank(stockCode)) {
                currentRowErrors.add("StockCode is blank");
            }

            String parseError = currentRowErrors.isEmpty() ? null : String.join("; ", currentRowErrors);

            return new ParsedRawRow(
                    sheetName,
                    excelRowNumber,
                    invoice,
                    stockCode,
                    description,
                    quantity,
                    invoiceDate,
                    price,
                    customerId,
                    country,
                    parseError
            );
        }

        private String getByHeader(String normalizedHeader) {
            Integer colIndex = headerColumnIndex.get(normalizedHeader);
            return colIndex != null ? currentRowCells.get(colIndex) : null;
        }

        private static String normalizeHeader(String header) {
            return header.trim().toLowerCase(Locale.ROOT);
        }

        private static boolean isBlank(String value) {
            return value == null || value.isBlank();
        }
    }
}
