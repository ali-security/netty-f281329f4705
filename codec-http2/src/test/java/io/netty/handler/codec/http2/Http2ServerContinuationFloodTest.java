/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License, version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at:
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */
package io.netty.handler.codec.http2;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.net.InetSocketAddress;

import static io.netty.handler.codec.http2.Http2CodecUtil.FRAME_HEADER_LENGTH;
import static io.netty.handler.codec.http2.Http2CodecUtil.connectionPrefaceBuf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end regression test for the HTTP/2 {@code CONTINUATION} frame flood (CVE-2026-33871).
 *
 * <p>A peer can open a header block with a {@code HEADERS} frame that does not carry {@code END_HEADERS} and then
 * send an unbounded number of tiny (or even empty) {@code CONTINUATION} frames. Empty fragments never grow the
 * header block, so the max header list size limit never kicks in and the server keeps burning CPU on frames that
 * never complete. The server must tear down the connection with {@code GOAWAY(ENHANCE_YOUR_CALM)} instead.
 *
 * <p>The flood is replayed against every server side codec builder, as each one of them builds its own
 * {@link DefaultHttp2FrameReader}.
 */
public class Http2ServerContinuationFloodTest {

    /**
     * Must be kept in sync with {@link Http2CodecUtil#DEFAULT_MAX_SMALL_CONTINUATION_FRAME}.
     */
    private static final int DEFAULT_MAX_SMALL_CONTINUATION_FRAMES = 16;

    private static final int CONFIGURED_MAX_SMALL_CONTINUATION_FRAMES = 4;

    private static final int FLOOD_SIZE = 10000;

    private static final long NO_GO_AWAY = -1;

    public enum ServerCodec {
        CONNECTION_HANDLER,
        FRAME_CODEC,
        MULTIPLEX_CODEC
    }

    private EmbeddedChannel channel;
    private Http2FrameInboundWriter inboundWriter;
    private ByteBuf outboundBytes;
    private long goAwayErrorCode = NO_GO_AWAY;

    @AfterEach
    public void tearDown() {
        if (outboundBytes != null) {
            outboundBytes.release();
            outboundBytes = null;
        }
        if (channel != null) {
            channel.close();
            releaseAll(true);
            releaseAll(false);
            channel = null;
        }
        inboundWriter = null;
    }

    @ParameterizedTest
    @EnumSource(ServerCodec.class)
    public void serverEnforcesDefaultLimitOnEmptyContinuationFrames(ServerCodec codec) throws Exception {
        setUp(codec, null);
        assertFloodIsRejected(DEFAULT_MAX_SMALL_CONTINUATION_FRAMES);
    }

    @ParameterizedTest
    @EnumSource(ServerCodec.class)
    public void serverEnforcesConfiguredLimitOnEmptyContinuationFrames(ServerCodec codec) throws Exception {
        setUp(codec, CONFIGURED_MAX_SMALL_CONTINUATION_FRAMES);
        assertFloodIsRejected(CONFIGURED_MAX_SMALL_CONTINUATION_FRAMES);
    }

    @ParameterizedTest
    @EnumSource(ServerCodec.class)
    public void serverAcceptsHeaderBlockBelowLimit(ServerCodec codec) throws Exception {
        setUp(codec, null);

        ByteBuf headerBlock = Unpooled.buffer();
        try {
            new HpackEncoder().encodeHeaders(1, headerBlock, new DefaultHttp2Headers()
                    .method("GET").scheme("https").authority("example.org").path("/"),
                    Http2HeadersEncoder.NEVER_SENSITIVE);
            // HEADERS carries the first byte of the header block, followed by empty CONTINUATION frames and the
            // final CONTINUATION frame with the rest of the block. HEADERS counts as the first small fragment.
            inboundWriter.writeInboundFrame(Http2FrameTypes.HEADERS, 1,
                    new Http2Flags().endOfHeaders(false).endOfStream(true), headerBlock.readRetainedSlice(1));
            for (int i = 0; i < DEFAULT_MAX_SMALL_CONTINUATION_FRAMES - 2; i++) {
                inboundWriter.writeInboundFrame(Http2FrameTypes.CONTINUATION, 1,
                        new Http2Flags().endOfHeaders(false), Unpooled.EMPTY_BUFFER);
            }
            inboundWriter.writeInboundFrame(Http2FrameTypes.CONTINUATION, 1,
                    new Http2Flags().endOfHeaders(true), headerBlock.retainedSlice());
        } finally {
            headerBlock.release();
        }
        drainOutbound();

        assertEquals(NO_GO_AWAY, goAwayErrorCode, "Server must accept a header block below the limit");
        assertTrue(channel.isOpen(), "Connection should still be open");
    }

    private void assertFloodIsRejected(int maxSmallContinuationFrames) {
        int accepted = flood();

        assertEquals(Http2Error.ENHANCE_YOUR_CALM.code(), goAwayErrorCode,
                "Server did not send a GOAWAY with ENHANCE_YOUR_CALM after " + accepted
                        + " empty CONTINUATION frames");
        // HEADERS counts as the first small fragment, so the n-th CONTINUATION frame is rejected.
        assertEquals(maxSmallContinuationFrames - 1, accepted,
                "Server should stop once the number of small CONTINUATION frames exceeds the limit");
        assertFalse(channel.isOpen(), "Connection should have been closed once the limit was exceeded");
    }

    @SuppressWarnings("deprecation")
    private void setUp(ServerCodec codec, Integer maxSmallContinuationFrames) throws Exception {
        final ChannelHandler handler;
        switch (codec) {
            case CONNECTION_HANDLER: {
                Http2ConnectionHandlerBuilder builder = new Http2ConnectionHandlerBuilder()
                        .server(true)
                        .frameListener(new Http2FrameAdapter());
                if (maxSmallContinuationFrames != null) {
                    builder.decoderEnforceMaxSmallContinuationFrames(maxSmallContinuationFrames);
                }
                handler = builder.build();
                break;
            }
            case FRAME_CODEC: {
                Http2FrameCodecBuilder builder = Http2FrameCodecBuilder.forServer();
                if (maxSmallContinuationFrames != null) {
                    builder.decoderEnforceMaxSmallContinuationFrames(maxSmallContinuationFrames);
                }
                handler = builder.build();
                break;
            }
            case MULTIPLEX_CODEC: {
                Http2MultiplexCodecBuilder builder =
                        Http2MultiplexCodecBuilder.forServer(new ReleasingChildHandler());
                if (maxSmallContinuationFrames != null) {
                    builder.decoderEnforceMaxSmallContinuationFrames(maxSmallContinuationFrames);
                }
                handler = builder.build();
                break;
            }
            default:
                throw new IllegalArgumentException("Unknown codec: " + codec);
        }

        outboundBytes = Unpooled.buffer();
        channel = new EmbeddedChannel();
        inboundWriter = new Http2FrameInboundWriter(channel);
        channel.connect(new InetSocketAddress(0));
        channel.pipeline().addLast(handler);
        channel.pipeline().fireChannelActive();

        // HTTP/2 handshake: client connection preface followed by the client SETTINGS frame.
        channel.writeInbound(connectionPrefaceBuf());
        inboundWriter.writeInboundSettings(new Http2Settings());
        drainOutbound();

        assertEquals(NO_GO_AWAY, goAwayErrorCode, "Handshake must not produce a GOAWAY frame");
    }

    /**
     * Opens a header block that is never finished and floods it with empty {@code CONTINUATION} frames. Returns
     * how many of them the server accepted before it closed the connection.
     */
    private int flood() {
        inboundWriter.writeInboundFrame(Http2FrameTypes.HEADERS, 1,
                new Http2Flags().endOfHeaders(false).endOfStream(true), Unpooled.EMPTY_BUFFER);
        drainOutbound();

        int accepted = 0;
        for (int i = 0; i < FLOOD_SIZE; i++) {
            if (!channel.isOpen()) {
                break;
            }
            try {
                inboundWriter.writeInboundFrame(Http2FrameTypes.CONTINUATION, 1,
                        new Http2Flags().endOfHeaders(false), Unpooled.EMPTY_BUFFER);
            } catch (Throwable cause) {
                // The server tore the connection down while we were still writing, which is exactly what the
                // limit is supposed to do.
                break;
            }
            drainOutbound();
            if (goAwayErrorCode != NO_GO_AWAY) {
                break;
            }
            accepted++;
        }
        drainOutbound();
        return accepted;
    }

    private void drainOutbound() {
        for (;;) {
            Object msg = channel.readOutbound();
            if (msg == null) {
                break;
            }
            if (msg instanceof ByteBuf) {
                ByteBuf buf = (ByteBuf) msg;
                try {
                    outboundBytes.writeBytes(buf);
                } finally {
                    buf.release();
                }
            } else {
                ReferenceCountUtil.release(msg);
            }
        }
        parseOutboundFrames();
    }

    /**
     * Parses whatever complete HTTP/2 frames the server produced so far and keeps track of the error code of the
     * first {@code GOAWAY}.
     */
    private void parseOutboundFrames() {
        while (outboundBytes.readableBytes() >= FRAME_HEADER_LENGTH) {
            int payloadLength = outboundBytes.getUnsignedMedium(outboundBytes.readerIndex());
            if (outboundBytes.readableBytes() < FRAME_HEADER_LENGTH + payloadLength) {
                break;
            }
            outboundBytes.skipBytes(3);
            byte frameType = outboundBytes.readByte();
            outboundBytes.skipBytes(1); // flags
            outboundBytes.skipBytes(4); // stream id
            int payloadEnd = outboundBytes.readerIndex() + payloadLength;
            if (frameType == Http2FrameTypes.GO_AWAY && goAwayErrorCode == NO_GO_AWAY) {
                // GOAWAY payload: 4 bytes last stream id, 4 bytes error code, then the debug data.
                goAwayErrorCode = outboundBytes.getUnsignedInt(outboundBytes.readerIndex() + 4);
            }
            outboundBytes.readerIndex(payloadEnd);
        }
        outboundBytes.discardReadBytes();
    }

    @ChannelHandler.Sharable
    private static final class ReleasingChildHandler extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ReferenceCountUtil.release(msg);
        }
    }

    private void releaseAll(boolean inbound) {
        for (;;) {
            Object msg = inbound ? channel.readInbound() : channel.readOutbound();
            if (msg == null) {
                return;
            }
            ReferenceCountUtil.release(msg);
        }
    }
}
