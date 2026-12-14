import com.decoverai.kosha.CountResult;
import com.decoverai.kosha.F;
import com.decoverai.kosha.Kosha;
import com.decoverai.kosha.Namespace;
import com.decoverai.kosha.NamespaceOptions;
import com.decoverai.kosha.SearchHit;
import com.decoverai.kosha.SearchOptions;
import com.decoverai.kosha.SearchResult;
import java.util.List;
import java.util.Map;

/**
 * Kosha quickstart: write ordinary documents, then search them.
 *
 * <pre>{@code
 * export KOSHA_HOST=http://localhost:8080 KOSHA_API_KEY=sk-kosha-dev
 * mvn -q compile exec:java
 * }</pre>
 */
public final class Quickstart {
    public static void main(String[] args) {
        Kosha client = Kosha.fromEnv(); // reads KOSHA_HOST and KOSHA_API_KEY
        String suffix = Long.toHexString(System.nanoTime() & 0xffff_ffffL);
        String nsName = "quickstart-" + suffix;

        Namespace docs = client.namespace(
                nsName,
                NamespaceOptions.builder().type("status", "keyword").build());

        docs.create(null, true);
        try {
            docs.upsert(List.of(
                    Map.of(
                            "id", "1",
                            "title", "breach of contract",
                            "status", "open",
                            "year", 2024),
                    Map.of(
                            "id", "2",
                            "title", "merger antitrust review",
                            "status", "closed",
                            "year", 2023)));

            SearchResult res = docs.search(
                    "breach",
                    SearchOptions.builder()
                            .filter(F.eq("status", "open"))
                            .limit(5)
                            .build());
            for (SearchHit hit : res.hits()) {
                System.out.println(hit.id() + " " + hit.score() + " " + hit.document().get("title"));
            }
            if (res.hits().size() != 1 || !"1".equals(res.hits().get(0).id())) {
                throw new IllegalStateException("unexpected hits: " + res.hits());
            }

            Map<String, Object> doc = docs.get("2")
                    .orElseThrow(() -> new IllegalStateException("doc 2 not found"));
            if (!Long.valueOf(2023L).equals(doc.get("year"))) {
                throw new IllegalStateException("unexpected doc 2: " + doc);
            }

            CountResult count = docs.count(null, true);
            System.out.println("count: " + count.count());
        } finally {
            client.deleteNamespace(docs.name());
        }
    }
}
