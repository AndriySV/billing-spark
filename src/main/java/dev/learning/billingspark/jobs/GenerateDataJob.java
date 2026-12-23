package dev.learning.billingspark.jobs;

import dev.learning.billingspark.generator.Defect;
import dev.learning.billingspark.generator.InvoiceGenerator;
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
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the raw input files for the pipeline. Plain Java, no Spark: writing a CSV file needs no cluster.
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

        Map<Defect, Long> counts = writeInvoices(outputDir.resolve("invoices/invoices.csv"), rows, seed, asOfDate);
        writeTaxRates(outputDir.resolve("tax_rates/tax_rates.csv"));

        LOG.info("Wrote {} invoice rows to {} (seed={}, asOfDate={})", rows, outputDir.toAbsolutePath(), seed, asOfDate);
        counts.forEach((defect, count) -> LOG.info("  {}: {}", defect, count));
    }

    static Map<Defect, Long> writeInvoices(Path file, int rows, long seed, LocalDate asOfDate) throws IOException {
        Map<Defect, Long> counts = new EnumMap<>(Defect.class);
        Files.createDirectories(file.getParent());
        try (BufferedWriter writer = Files.newBufferedWriter(file)) {
            writer.write(RawInvoice.CSV_HEADER);
            writer.newLine();
            new InvoiceGenerator(seed, asOfDate).generate(rows, row -> {
                counts.merge(row.defect(), 1L, Long::sum);
                writeLine(writer, row.invoice().toCsvLine());
            });
        }
        return counts;
    }

    static void writeTaxRates(Path file) throws IOException {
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
