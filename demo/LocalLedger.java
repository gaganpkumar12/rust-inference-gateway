// Use the same DynamoDB Local distribution as Compose. The CLI listens
// on all interfaces, so bind Jetty explicitly to private IPv4 loopback.
import java.net.InetSocketAddress;
import org.eclipse.jetty.server.Server;
import software.amazon.dynamodb.services.local.server.LocalDynamoDBRequestHandler;
import software.amazon.dynamodb.services.local.server.LocalDynamoDBServerHandler;

public final class LocalLedger {
    public static void main(String[] args) throws Exception {
        var db = new LocalDynamoDBRequestHandler(0, true, null, true, false);
        var server = new Server(new InetSocketAddress("127.0.0.1", Integer.parseInt(args[0])));
        server.setHandler(new LocalDynamoDBServerHandler(db, null));
        server.setStopAtShutdown(true);
        server.start();
        server.join();
    }
}
