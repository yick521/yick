package com.zhugeio.etl.dwkudu.ip;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.zhugeio.etl.dwkudu.Config;
import com.zhugeio.etl.dwkudu.service.HdfsFileScaner;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Instances of this class provide a reader for the AW DB format. IP
 * addresses can be looked up using the <code>get</code> method.
 */
public class AWReader implements Closeable {
    private static final int DATA_SECTION_SEPARATOR_SIZE = 16;
    private static final byte[] METADATA_START_MARKER = {(byte) 0xAB,
            (byte) 0xCD, (byte) 0xEF, 'i', 'p', 'p', 'l', 'u', 's', '3', '6', '0', '.',
            'c', 'o', 'm'};

    private static int ipV4Start;
    private static Metadata metadata;
    private static AtomicReference<BufferHolder> bufferHolderReference;
    private static NodeCache cache;

    private static AwdbMetaData metadataIpv6;
    private static AtomicReference<BufferHolder> bufferRefIpv6;
    private static NodeCache cacheIpv6;
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static boolean enableIpv6FileWatch = false;

    private static boolean enableFileWatch = false;
    private static Long lastModifyTime = 0L;
    private static ReentrantLock lock = new ReentrantLock();

    static {
        try {
            init();
        } catch (Exception e) {
            e.printStackTrace();
            throw new ExceptionInInitializerError("IP.class init fails");
        }
    }

    public static void init() throws Exception {
        String reloadFlag = Config.getPropForIPFile(Config.RELOAD_IP_FILE()).trim();
        if (reloadFlag.contentEquals("true")) {
            enableFileWatch = true;
        }
        String reloadIpv6 = Config.getPropForIPFile(Config.RELOAD_IPV6_FILE()).trim();
        if (reloadIpv6.contentEquals("true")) {
            enableIpv6FileWatch = true;
        }

        String ipFileDir = Config.getPropForIPFile(Config.IP_FILE_DIR());
        load(ipFileDir, "v4");

        String ipv6FileDir = Config.getPropForIPFile(Config.IPV6_FILE_DIR());
        String ipv6Load = Config.getPropForIPFile(Config.IPV6_LOAD()).trim();
        if (ipv6Load.contentEquals("true")) {
            load(ipv6FileDir, "v6");
        }
    }

    public static void load(String ipFileDir, String ipVersion) throws Exception {
        FileStatus fileStatus = HdfsFileScaner.getRecentFileInfo(ipFileDir);
        load(fileStatus, ipVersion);
        if (enableFileWatch && ipVersion.equals("v4")) {
            watch(ipFileDir, ipVersion);
        }
        if (enableIpv6FileWatch && ipVersion.equals("v6")) {
            watch(ipFileDir, ipVersion);
        }
    }

    private static void load(FileStatus fileStatus, String ipVersion) throws Exception {
        if (fileStatus == null) {
            throw new Exception("There's something wrong with the ip data file in HDFS. Please check the hdfs path:" + Config.getPropForIPFile(Config.IP_FILE_DIR()));
        }
        lastModifyTime = fileStatus.getModificationTime();
        lock.lock();
        FSDataInputStream fInput = null;
        try {
            fInput = HdfsFileScaner.filesystem().open(fileStatus.getPath());
            BufferHolder bufferHolder = new BufferHolder(fInput);

            if (ipVersion.equals("v4")) {
                bufferHolderReference = new AtomicReference<>(
                        bufferHolder);

                cache = NoCache.getInstance();

                ByteBuffer buffer = bufferHolder.get();
                int start = findMetadataStart(buffer, "<InputStream>");

                Decoder metadataDecoder = new Decoder(cache, buffer, start);
                metadata = new Metadata(metadataDecoder.decode(start));
            }

            if (ipVersion.equals("v6")) {
                bufferRefIpv6 = new AtomicReference<>(bufferHolder);
                cacheIpv6 = AwdbNoCacheImpl.getInstance();
                ByteBuffer buffer = bufferHolder.get();

                int num = 0;
                for (int i = 0; i < 2; i++) {
                    num = (num << 8) | (buffer.get() & 0xFF);
                }

                AwdbDataParser awdbDataParser = new AwdbDataParser(cacheIpv6, buffer);
                metadataIpv6 = awdbDataParser.parseMeta(num);
            }
        } finally {
            fInput.close();
            lock.unlock();
        }
    }

    private static void watch(String ipDIr, String ipVersion) {

        long rate = Config.getIntForIPFile(Config.RELOAD_RATE_SECOND());
        Executors.newScheduledThreadPool(1).scheduleAtFixedRate(new Runnable() {
            @Override
            public void run() {
                try {
                    FileStatus fileStatus = HdfsFileScaner.getRecentFileInfo(ipDIr);
                    long time = fileStatus.getModificationTime();
                    if (time > lastModifyTime) {
                        System.out.println("ip data file will reload in time :" + new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(time)) + ":");
                        load(fileStatus, ipVersion);
                    }
                } catch (Exception e) {
                    System.err.println("Loading ip data file fails in " + new Date());
                    System.exit(1);
                }

            }
        }, rate * 1000L, rate * 1000L, TimeUnit.MILLISECONDS);
    }


    /**
     * The file mode to use when opening a AW DB.
     */
    public enum FileMode {
        /**
         * The default file mode. This maps the database to virtual memory. This
         * often provides similar performance to loading the database into real
         * memory without the overhead.
         */
        MEMORY_MAPPED,
        /**
         * Loads the database into memory when the reader is constructed.
         */
        MEMORY
    }


    public AWReader() {

    }

    /**
     * Constructs a Reader for the AW DB format, with no caching. The file
     * passed to it must be a valid AW DB file such as a GeoIP2 database
     * file.
     *
     * @param database the AW DB file to use.
     * @throws IOException if there is an error opening or reading from the file.
     */
    public AWReader(File database) throws IOException {
        this(database, NoCache.getInstance());
    }

    /**
     * Constructs a Reader for the AW DB format, with the specified backing
     * cache. The file passed to it must be a valid AW DB file such as a
     * GeoIP2 database file.
     *
     * @param database the AW DB file to use.
     * @param cache    backing cache instance
     * @throws IOException if there is an error opening or reading from the file.
     */
    public AWReader(File database, NodeCache cache) throws IOException {
        this(database, FileMode.MEMORY_MAPPED, cache);
    }

    /**
     * Constructs a Reader with no caching, as if in mode
     * {@link FileMode#MEMORY}, without using a <code>File</code> instance.
     *
     * @param source the InputStream that contains the AW DB file.
     * @throws IOException if there is an error reading from the Stream.
     */
    public AWReader(InputStream source) throws IOException {
        this(source, NoCache.getInstance());
    }

    /**
     * Constructs a Reader with the specified backing cache, as if in mode
     * {@link FileMode#MEMORY}, without using a <code>File</code> instance.
     *
     * @param source the InputStream that contains the AW DB file.
     * @param cache  backing cache instance
     * @throws IOException if there is an error reading from the Stream.
     */
    public AWReader(InputStream source, NodeCache cache) throws IOException {
        this(new BufferHolder(source), "<InputStream>", cache);
    }

    /**
     * Constructs a Reader for the AW DB format, with no caching. The file
     * passed to it must be a valid AW DB file such as a GeoIP2 database
     * file.
     *
     * @param database the AW DB file to use.
     * @param fileMode the mode to open the file with.
     * @throws IOException if there is an error opening or reading from the file.
     */
    public AWReader(File database, FileMode fileMode) throws IOException {
        this(database, fileMode, NoCache.getInstance());
    }

    /**
     * Constructs a Reader for the AW DB format, with the specified backing
     * cache. The file passed to it must be a valid AW DB file such as a
     * GeoIP2 database file.
     *
     * @param database the AW DB file to use.
     * @param fileMode the mode to open the file with.
     * @param cache    backing cache instance
     * @throws IOException if there is an error opening or reading from the file.
     */
    public AWReader(File database, FileMode fileMode, NodeCache cache) throws IOException {
        this(new BufferHolder(database, fileMode), database.getName(), cache);
    }

    private AWReader(BufferHolder bufferHolder, String name, NodeCache cache) throws IOException {
        this.bufferHolderReference = new AtomicReference<>(
                bufferHolder);

        if (cache == null) {
            throw new NullPointerException("Cache cannot be null");
        }
        this.cache = cache;

        ByteBuffer buffer = bufferHolder.get();
        int start = this.findMetadataStart(buffer, name);

        Decoder metadataDecoder = new Decoder(this.cache, buffer, start);
        this.metadata = new Metadata(metadataDecoder.decode(start));

        this.ipV4Start = this.findIpV4StartNode(buffer);
    }

    /**
     * Looks up <code>ipAddress</code> in the AW DB.
     *
     * @param ipAddress the IP address to look up.
     * @return the record data for the IP address.
     * @throws IOException if a file I/O error occurs.
     */
    public static String[] get(InetAddress ipAddress) throws IOException {
        String country = "";
        String prov = "";
        String city = "";
        if (ipAddress instanceof Inet4Address) {
            JsonNode value = getRecord(ipAddress).getData();
            country = new String(value.get("country").textValue().trim().getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
            prov = new String(value.get("multiAreas").get(0).get("prov").textValue().trim().getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
            city = new String(value.get("multiAreas").get(0).get("city").textValue().trim().getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
        }
        if (ipAddress instanceof Inet6Address) {
            JsonNode value = findIpLocation(ipAddress);
            country = new String(value.get("country").textValue().trim().getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
            prov = new String(value.get("province").textValue().trim().getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
            city = new String(value.get("city").textValue().trim().getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
            System.out.println("ipv6 : " + ipAddress.getHostName() + " convert to : " + country + "," + prov + "," + city);
        }
        return new String[]{country, prov, city};
    }

    /**
     * Looks up <code>ipAddress</code> in the AW DB.
     *
     * @param ipAddress the IP address to look up.
     * @return the record for the IP address. If there is no data for the
     * address, the non-null {@link Record} will still be returned.
     * @throws IOException if a file I/O error occurs.
     */
    public static Record getRecord(InetAddress ipAddress)
            throws IOException {
        ByteBuffer buffer = getBufferHolder().get();
        byte[] rawAddress = ipAddress.getAddress();

        int bitLength = rawAddress.length * 8;
        int record = startNode(bitLength);
        int nodeCount = metadata.getNodeCount();

        int pl = 0;
        for (; pl < bitLength && record < nodeCount; pl++) {
            int b = 0xFF & rawAddress[pl / 8];
            int bit = 1 & (b >> 7 - (pl % 8));
            record = readNode(buffer, record, bit);
        }

        JsonNode dataRecord = null;
        if (record > nodeCount) {
            // record is a data pointer
            dataRecord = resolveDataPointer(buffer, record);
        }

        return new Record(dataRecord, ipAddress, pl);
    }

    private static BufferHolder getBufferHolder() throws ClosedDatabaseException {
        BufferHolder bufferHolder = bufferHolderReference.get();
        if (bufferHolder == null) {
            throw new ClosedDatabaseException();
        }
        return bufferHolder;
    }

    private static int startNode(int bitLength) {
        // Check if we are looking up an IPv4 address in an IPv6 tree. If this
        // is the case, we can skip over the first 96 nodes.
        if (metadata.getIpVersion() == 6 && bitLength == 32) {
            return ipV4Start;
        }
        // The first node of the tree is always node 0, at the beginning of the
        // value
        return 0;
    }

    private int findIpV4StartNode(ByteBuffer buffer)
            throws InvalidDatabaseException {
        if (this.metadata.getIpVersion() == 4) {
            return 0;
        }

        int node = 0;
        for (int i = 0; i < 96 && node < this.metadata.getNodeCount(); i++) {
            node = this.readNode(buffer, node, 0);
        }
        return node;
    }

    private static int readNode(ByteBuffer buffer, int nodeNumber, int index)
            throws InvalidDatabaseException {
        int baseOffset = nodeNumber * metadata.getNodeByteSize();

        switch (metadata.getRecordSize()) {
            case 24:
                buffer.position(baseOffset + index * 3);
                return Decoder.decodeInteger(buffer, 0, 3);
            case 28:
                int middle = buffer.get(baseOffset + 3);

                if (index == 0) {
                    middle = (0xF0 & middle) >>> 4;
                } else {
                    middle = 0x0F & middle;
                }
                buffer.position(baseOffset + index * 4);
                return Decoder.decodeInteger(buffer, middle, 3);
            case 32:
                buffer.position(baseOffset + index * 4);
                return Decoder.decodeInteger(buffer, 0, 4);
            default:
                throw new InvalidDatabaseException("Unknown record size: "
                        + metadata.getRecordSize());
        }
    }

    private static JsonNode resolveDataPointer(ByteBuffer buffer, int pointer)
            throws IOException {
        int resolved = (pointer - metadata.getNodeCount())
                + metadata.getSearchTreeSize();

        if (resolved >= buffer.capacity()) {
            throw new InvalidDatabaseException(
                    "The AW DB file's search tree is corrupt: "
                            + "contains pointer larger than the database.");
        }

        // We only want the data from the decoder, not the offset where it was
        // found.
        Decoder decoder = new Decoder(cache, buffer,
                metadata.getSearchTreeSize() + DATA_SECTION_SEPARATOR_SIZE);
        return decoder.decode(resolved);
    }

    /*
     * Apparently searching a file for a sequence is not a solved problem in
     * Java. This searches from the end of the file for metadata start.
     *
     * This is an extremely naive but reasonably readable implementation. There
     * are much faster algorithms (e.g., Boyer-Moore) for this if speed is ever
     * an issue, but I suspect it won't be.
     */
    private static int findMetadataStart(ByteBuffer buffer, String databaseName)
            throws InvalidDatabaseException {
        int fileSize = buffer.capacity();

        FILE:
        for (int i = 0; i < fileSize - METADATA_START_MARKER.length + 1; i++) {
            for (int j = 0; j < METADATA_START_MARKER.length; j++) {
                byte b = buffer.get(fileSize - i - j - 1);
                if (b != METADATA_START_MARKER[METADATA_START_MARKER.length - j
                        - 1]) {
                    continue FILE;
                }
            }
            return fileSize - i;
        }
        throw new InvalidDatabaseException(
                "Could not find a AW DB metadata marker in this file ("
                        + databaseName + "). Is this a valid AW DB file?");
    }

    /**
     * @return the metadata for the AW DB file.
     */
    public Metadata getMetadata() {
        return this.metadata;
    }

    /**
     * 在awdb文件中查找ip地址的位置
     *
     * @param ipAddr IP地址
     * @return ip地址位置
     */
    private static JsonNode findIpLocation(InetAddress ipAddr) throws IOException {
        int nodeIndex = 0;
        nodeIndex = findTreeIndex(ipAddr, nodeIndex);

        int pointer = metadataIpv6.getBaseOffset() + nodeIndex - metadataIpv6.getNodeCount() - 10;
        switch (metadataIpv6.getDecodeType()) {
            case 1:
                return decodeContentStructure(pointer);
            case 2:
                return decodeContentDirect(pointer);
            default:
                return new TextNode("Invalid decode type: " + metadataIpv6.getDecodeType());
        }
    }

    /**
     * 解析awdb内容
     *
     * @param offset 偏移量
     * @return ip地址位置
     * @throws IOException 打开或读取失败
     */
    private static JsonNode decodeContentStructure(int offset) throws IOException {
        JsonNode valuesJson = parseDataPointer(offset);

        return mapKeyValue(metadataIpv6.getColumns(), valuesJson);
    }

    /**
     * 数据索引指向内容直接解析，以\t分割
     *
     * @param offset 偏移量
     * @return ip地址位置
     * @throws IOException 打开或读取失败
     */
    private static JsonNode decodeContentDirect(int offset) throws IOException {
        ByteBuffer buffer = getBuffer().get();
        int position = buffer.position();
        buffer.position(offset);

        int dataLen = AwdbDataParser.buffer2Integer(buffer, 0, 4);

        buffer.limit(offset + 4 + dataLen);
        String[] values = StandardCharsets.UTF_8.newDecoder().decode(buffer).toString().split("\t");
        buffer.position(position);

        Map<String, JsonNode> result = new HashMap<>(metadataIpv6.getColumns().size());
        for (int i = 0; i < metadataIpv6.getColumns().size(); i++) {
            String value = values.length - i > 0 ? values[i] : "";
            result.put((String) metadataIpv6.getColumns().get(i), new TextNode(value));
        }

        return new ObjectNode(OBJECT_MAPPER.getNodeFactory(), Collections.unmodifiableMap(result));
    }

    /**
     * 根据数据索引解析数据
     *
     * @param offset 偏移量
     * @return 数据
     */
    private static JsonNode parseDataPointer(int offset) throws IOException {
        ByteBuffer buffer = getBuffer().get();

        AwdbDataParser awdbDataParser = new AwdbDataParser(cacheIpv6, buffer, metadataIpv6.getBaseOffset());

        return awdbDataParser.parseData(offset);
    }


    /**
     * 查找数据索引
     *
     * @param ipAddress IP地址
     * @return 索引位置
     */
    private static int findTreeIndex(InetAddress ipAddress, int nodeIndex) throws IOException {
        ByteBuffer buffer = getBuffer().get();
        byte[] rawAddr = ipAddress.getAddress();

        int bitLength = rawAddr.length * 8;
        int nodeCount = metadataIpv6.getNodeCount();

        for (int pl = 0; pl < bitLength && nodeIndex < nodeCount; pl++) {
            int b = 0xFF & rawAddr[pl / 8];
            int bit = 1 & (b >> 7 - (pl % 8));
            nodeIndex = readNodeIndex(buffer, nodeIndex, bit);
        }

        // 每个节点由两条记录组成，每条记录都是指向文件中地址的指针。如果记录值大于搜索树中的节点数，则实际指针值指向数据部分
        if (nodeIndex == nodeCount) {
            return 0;
        } else if (nodeIndex > nodeCount) {
            return nodeIndex;
        }

        throw new IOException("Invalid node_index in search tree");
    }

    /**
     * 查找索引位置
     *
     * @param buffer    数据
     * @param nodeIndex 节点索引
     * @param bit       二进制位
     * @return 索引位置
     */
    private static int readNodeIndex(ByteBuffer buffer, int nodeIndex, int bit) {
        int offset = nodeIndex * metadataIpv6.getByteLen() * 2 + bit * metadataIpv6.getByteLen() + metadataIpv6.getStartLength();
        buffer.position(offset);
        return AwdbDataParser.buffer2Integer(buffer, 0, metadataIpv6.getByteLen());
    }

    /**
     * 获取buffer
     *
     * @return AwdbBufferHolder
     */
    private static BufferHolder getBuffer() throws ClosedDatabaseException {
        BufferHolder awdbBufferHolder = bufferRefIpv6.get();
        if (awdbBufferHolder == null) {
            throw new ClosedDatabaseException();
        }
        return awdbBufferHolder;
    }

    /**
     * key和value映射
     *
     * @param keys   key列表
     * @param values value列表
     * @return JsonNode对象
     */
    private static JsonNode mapKeyValue(List<Object> keys, JsonNode values) {
        Map<String, JsonNode> resultDict = new HashMap<>(keys.size());

        if (keys.size() == values.size()) {
            for (int i = 0; i < keys.size(); i++) {
                resultDict.put((String) keys.get(i), values.get(i));
            }
        } else {
            for (int i = 0; i < values.size() - 1; i++) {
                resultDict.put((String) keys.get(i), values.get(i));
            }

            String multiAreasName = (String) keys.get(keys.size() - 2);
            List<?> keysList = (List<?>) keys.get(keys.size() - 1);
            JsonNode valuesJsonNode = values.get(values.size() - 1);

            ArrayNode nodes = new ArrayNode(OBJECT_MAPPER.getNodeFactory());
            for (JsonNode value : valuesJsonNode) {
                Map<String, JsonNode> tempDic = new HashMap<>(keysList.size());

                for (int i = 0; i < keysList.size(); i++) {
                    tempDic.put((String) keysList.get(i), value.get(i));
                }
                nodes.add(new ObjectNode(OBJECT_MAPPER.getNodeFactory(), Collections.unmodifiableMap(tempDic)));
            }
            resultDict.put(multiAreasName, nodes);
        }

        return new ObjectNode(OBJECT_MAPPER.getNodeFactory(), Collections.unmodifiableMap(resultDict));
    }

    /**
     * <p>
     * Closes the database.
     * </p>
     * <p>
     * If you are using <code>FileMode.MEMORY_MAPPED</code>, this will
     * <em>not</em> unmap the underlying file due to a limitation in Java's
     * <code>MappedByteBuffer</code>. It will however set the reference to
     * the buffer to <code>null</code>, allowing the garbage collector to
     * collect it.
     * </p>
     *
     * @throws IOException if an I/O error occurs.
     */
    @Override
    public void close() throws IOException {
        this.bufferHolderReference.set(null);
        this.bufferRefIpv6.set(null);
    }
}
