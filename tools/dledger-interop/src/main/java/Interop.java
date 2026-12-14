import io.openmessaging.storage.dledger.client.DLedgerClient;
import io.openmessaging.storage.dledger.protocol.AppendEntryResponse;
import io.openmessaging.storage.dledger.protocol.GetEntriesResponse;

public class Interop {
    public static void main(String[] args) {
        String peers = args.length > 0 ? args[0] : "n1-127.0.0.1:41911";
        DLedgerClient client = new DLedgerClient("g", peers);
        try {
            client.startup();
            AppendEntryResponse append = client.append("hello".getBytes());
            System.out.println("APPEND code=" + append.getCode() + " index=" + append.getIndex()
                + " leader=" + append.getLeaderId() + " term=" + append.getTerm());
            GetEntriesResponse get = client.get(1);
            System.out.println("GET code=" + get.getCode() + " entries="
                + (get.getEntries() == null ? "null" : get.getEntries().size()));
            if (append.getCode() != 200) {
                System.exit(2);
            }
        } finally {
            client.shutdown();
        }
    }
}
