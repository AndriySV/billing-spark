package dev.learning.billingspark.jobs;

import dev.learning.billingspark.generator.Defect;
import dev.learning.billingspark.generator.Discrepancy;
import dev.learning.billingspark.generator.InvoiceGenerator;
import dev.learning.billingspark.generator.ProviderExportGenerator;
import dev.learning.billingspark.generator.ProviderRecord;
import dev.learning.billingspark.generator.RawInvoice;
import dev.learning.billingspark.model.InvoiceSchemas;
import dev.learning.billingspark.model.ReferenceData;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the raw input files for the pipeline: our invoices, tax rates, and the payment provider's export. Plain Java, no Spark: writing a CSV file needs no cluster.
 * Args (all optional): [outputDir=data/raw] [rows=100000] [seed=42] [asOfDate=today, yyyy-MM-dd]
 * The same seed and asOfDate give exactly the same files.
 *
 * Output: one folder per dataset, because Spark reads a folder, not one file.
 * Files are not compressed: Spark can split a plain CSV into many partitions, but a .gz file only into one.
 */
public final class GenerateDataJob {

    private static final Logger LOG = LoggerFactory.getLogger(GenerateDataJob.class);

    public static void main(String[] args) throws IOException {
        Path outputDir = Path.of(args.length > 0 ? args[0] : "data/raw");
        int rows = args.length > 1 ? Integer.parseInt(args[1]) : 100_000;
        long seed = args.length > 2 ? Long.parseLong(args[2]) : 42L;
        LocalDate asOfDate = args.length > 3 ? LocalDate.parse(args[3]) : LocalDate.now();

        Counts counts = writeRawData(outputDir, rows, seed, asOfDate);

        LOG.info("Wrote {} invoice rows to {} (seed={}, asOfDate={})", rows, outputDir.toAbsolutePath(), seed, asOfDate);
        counts.defects().forEach((defect, count) -> LOG.info("  {}: {}", defect, count));
        LOG.info("Provider export, planted discrepancies:");
        counts.discrepancies().forEach((discrepancy, count) -> LOG.info("  {}: {}", discrepancy, count));
    }

    /** How many rows got each label: the expected results of CleanInvoicesJob and ReconcileJob. */
    record Counts(Map<Defect, Long> defects, Map<Discrepancy, Long> discrepancies) {
    }

    /**
     * Writes all raw files under rawDir: invoices/, provider_export/ (in the same pass) and tax_rates/.
     * The provider export is made only from valid invoices (Defect.NONE): exactly the rows that end up in clean/.
     */
    static Counts writeRawData(Path rawDir, int rows, long seed, LocalDate asOfDate) throws IOException {
        Map<Defect, Long> defects = new EnumMap<>(Defect.class);
        Map<Discrepancy, Long> discrepancies = new EnumMap<>(Discrepancy.class);
        ProviderExportGenerator provider = new ProviderExportGenerator(seed);
        Path invoicesFile = rawDir.resolve("invoices/invoices.csv");
        Path providerFile = rawDir.resolve("provider_export/provider_export.csv");
        Files.createDirectories(invoicesFile.getParent());
        Files.createDirectories(providerFile.getParent());
        try (BufferedWriter invoices = Files.newBufferedWriter(invoicesFile);
                BufferedWriter providerExport = Files.newBufferedWriter(providerFile)) {
            writeLine(invoices, RawInvoice.CSV_HEADER);
            writeLine(providerExport, ProviderRecord.CSV_HEADER);
            Consumer<ProviderRecord> providerOut = record -> writeLine(providerExport, record.toCsvLine());
            new InvoiceGenerator(seed, asOfDate).generate(rows, row -> {
                defects.merge(row.defect(), 1L, Long::sum);
                writeLine(invoices, row.invoice().toCsvLine());
                if (row.defect() == Defect.NONE) {
                    discrepancies.merge(provider.export(row.invoice(), providerOut), 1L, Long::sum);
                }
            });
            long validInvoices = defects.getOrDefault(Defect.NONE, 0L);
            discrepancies.put(Discrepancy.MISSING_INTERNAL, provider.unknownRecords(validInvoices, providerOut));
        }
        writeTaxRates(rawDir.resolve("tax_rates/tax_rates.csv"));
        return new Counts(defects, discrepancies);
    }

    private static void writeTaxRates(Path file) throws IOException {
        Files.createDirectories(file.getParent());
        List<String> lines = Stream.concat(
                        Stream.of(String.join(",", InvoiceSchemas.TAX_RATES.fieldNames())),
                        ReferenceData.COUNTRIES.stream().map(c -> c.code() + "," + c.taxRate().toPlainString()))
                .toList();
        Files.write(file, lines);
    }

    private static void writeLine(BufferedWriter writer, String line) {
        try {
            writer.write(line);
            writer.newLine();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
