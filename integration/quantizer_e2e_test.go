package integration_test

// Exercise both encodings across creation, indexing, search and status RPCs.

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "stratum/api/proto/stratum"
)

// quantizerTestDim 是这些用例的向量维度。取得比默认嵌向量的玩具维度大，是为了
// 让「每维量化后的字节数」在产物里占主导：维度太小的话 HNSW 图边开销会盖过
// 向量载荷，量化省下的那部分就看不出来了。
const quantizerTestDim = 128

// quantizerVariant 描述「开哪一种量化」。
type quantizerVariant struct {
	name      string
	enum      string // 控制台/API 面的枚举名，日志用
	wantProto pb.QuantizerType
}

func quantizerVariants() []quantizerVariant {
	return []quantizerVariant{
		{name: "fp16", enum: "QUANTIZER_FP16", wantProto: pb.QuantizerType_QUANTIZER_FP16},
		{name: "sq8", enum: "QUANTIZER_SQ8", wantProto: pb.QuantizerType_QUANTIZER_SQ8},
	}
}

func (n *realNode) createKBWithQuantizer(ctx context.Context, name string, v quantizerVariant) (string, int64) {
	n.t.Helper()
	resp, err := n.KB.CreateKnowledgeBase(ctx, &pb.CreateKnowledgeBaseRequest{
		Name:             name,
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: "mock-embed",
			ModelId:     "m1",
		},
		Quantizer: v.wantProto,
	})
	if err != nil {
		n.t.Fatalf("node %d: CreateKnowledgeBase(%s): %v", n.nodeID, v.name, err)
	}
	v1 := seedRootVersion(n.t, n.raftNode, ctx, resp.KnowledgeBaseId)
	return resp.KnowledgeBaseId, v1
}

// indexArtifactSize 返回某版本在本地磁盘上的索引产物字节数。
// 布局是 <IndexDataDir>/index/<kbID>/<versionID>.index（internal/index/impl.go
// 的 indexFilePath），而 realNode 把 IndexDataDir 设在 <baseDir>/indexdata
// （integration/e2e_test.go 的 newRealNodeWithAddrsAndDirOpts）。这里只数
// Faiss 产物，不含 .index.ids / .index.mem / .index.used 这些旁车。
func indexArtifactSize(t *testing.T, n *realNode, kbID string, versionID int64) int64 {
	t.Helper()
	p := filepath.Join(n.baseDir, "indexdata", "index", kbID, fmt.Sprintf("%d.index", versionID))
	st, err := os.Stat(p)
	if err != nil {
		t.Fatalf("index artifact %s: %v", p, err)
	}
	return st.Size()
}

// Test both encodings on the same input.
// 数据后断言：量化器落库可见、查询命中、SQ 形态的产物字节数按压缩比排序。
func TestRealStack_QuantizerEnabledEndToEnd(t *testing.T) {
	vecAddr := startVecstoreServerForTest(t)
	embedURL := startMockEmbedForTest(t, quantizerTestDim)

	node := newRealNode(t, 1, nil, vecAddr, embedURL)
	leader := waitForLeader(t, node)
	ctx := context.Background()

	// Keep the original almost-collinear texts as a near-tie cohort. For
	// identity checks use deterministic, separated vectors (Faiss accuracy tests).
	const docs = 80
	contents := make([]string, docs)
	changes := make([]*pb.DocChange, docs)
	for i := range contents {
		if i < 40 {
			contents[i] = fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("fixture-%d", i))))
		} else {
			contents[i] = fmt.Sprintf("doc-%d content", i-40)
		}
		changes[i] = &pb.DocChange{
			Op:      pb.ChangeOp_CHANGE_OP_ADD,
			DocId:   fmt.Sprintf("doc-%d", i),
			Content: contents[i],
		}
	}

	sizes := make(map[string]int64, len(quantizerVariants()))

	for _, v := range quantizerVariants() {
		t.Run(v.name, func(t *testing.T) {
			kbID, v1 := leader.createKBWithQuantizer(ctx, "q-"+v.name, v)

			// --- 1. 元数据：量化器必须原样落库、原样回读 ---
			kb, err := leader.KB.GetKnowledgeBase(ctx, &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: kbID})
			if err != nil {
				t.Fatalf("GetKnowledgeBase(%s): %v", kbID, err)
			}
			info := kb.KnowledgeBase
			if info.Quantizer != v.wantProto {
				t.Fatalf("%s: 量化器回读 = %v, want %v", v.enum, info.Quantizer, v.wantProto)
			}

			// --- 2. 可用性：写入 → 索引 READY → 查询命中 ---
			resp, err := leader.KB.CreateVersion(ctx, &pb.CreateVersionRequest{
				KnowledgeBaseId: kbID,
				ParentVersionId: v1,
				Changes:         changes,
			})
			if err != nil {
				t.Fatalf("%s: CreateVersion: %v", v.enum, err)
			}
			v2 := resp.VersionId
			leader.waitVersionReady(ctx, kbID, v2)

			for _, wantDoc := range []string{"doc-0", "doc-17", "doc-39"} {
				vec := contentVector(contents[docIndex(t, wantDoc, docs)], quantizerTestDim)
				res := leader.query(ctx, kbID, v2, vec, 10)
				if r := findResult(res, wantDoc); r == nil {
					t.Fatalf("%s: 查询 %s 未命中；topK=%d 结果 %+v", v.enum, wantDoc, 10, res)
				}
			}

			// Near ties can swap rank after quantization. Check the actual
			// FP32 similarity of returned documents rather than their identity.
			q := contentVector(contents[57], quantizerTestDim)
			hits := leader.query(ctx, kbID, v2, q, 10)
			if len(hits) != 10 {
				t.Fatalf("near-tie hits: %d", len(hits))
			}
			for _, hit := range hits {
				var similarity float32
				for j, x := range contentVector(hit.Content, quantizerTestDim) {
					similarity += q[j] * x
				}
				if similarity < 0.999 {
					t.Fatalf("near-tie hit %s cosine %f", hit.DocId, similarity)
				}
			}

			// --- 3. 量化真的生效：产物字节数 ---
			size := indexArtifactSize(t, leader, kbID, v2)
			sizes[v.name] = size
			t.Logf("%s: v%d 索引产物 %d 字节（%d 个 chunk，dim=%d）",
				v.enum, v2, size, docs, quantizerTestDim)
		})
	}
	if sq8, fp16 := sizes["sq8"], sizes["fp16"]; sq8 == 0 || sq8 >= fp16 {
		t.Fatalf("expected smaller SQ8 index: sq8=%d fp16=%d", sq8, fp16)
	}
}

// docIndex 把 "doc-17" 解析回下标，避免测试里写字面量下标和在内容表之间漂移。
func docIndex(t *testing.T, docID string, docs int) int {
	t.Helper()
	var i int
	if _, err := fmt.Sscanf(docID, "doc-%d", &i); err != nil {
		t.Fatalf("解析 doc ID %q: %v", docID, err)
	}
	if i < 0 || i >= docs {
		t.Fatalf("doc ID %q 越界（共 %d 篇）", docID, docs)
	}
	return i
}

// TestRealStack_QuantizerIsVisibleInSystemStatus 是「打开量化」的运维侧证据：
// 控制台/系统状态必须能看出一个 KB 开了哪种量化，否则运维无法判断某个库是
// 全精度还是量化形态（v13 §3.3 的内存记账口径也依赖这一点）。
func TestRealStack_QuantizerIsVisibleInSystemStatus(t *testing.T) {
	vecAddr := startVecstoreServerForTest(t)
	embedURL := startMockEmbedForTest(t, quantizerTestDim)

	node := newRealNode(t, 1, nil, vecAddr, embedURL)
	leader := waitForLeader(t, node)
	ctx := context.Background()

	v := quantizerVariant{name: "sq8", enum: "QUANTIZER_SQ8", wantProto: pb.QuantizerType_QUANTIZER_SQ8}
	kbID, _ := leader.createKBWithQuantizer(ctx, "q-status", v)

	resp, err := leader.KB.ListKnowledgeBases(ctx, &pb.ListKnowledgeBasesRequest{})
	if err != nil {
		t.Fatalf("ListKnowledgeBases: %v", err)
	}
	for _, kb := range resp.KnowledgeBases {
		if kb.KnowledgeBaseId != kbID {
			continue
		}
		if kb.Quantizer != v.wantProto {
			t.Fatalf("列表里的量化器 = %v, want %v", kb.Quantizer, v.wantProto)
		}
		if !strings.Contains(kb.KnowledgeBaseId, "q-status") {
			t.Logf("KB ID 由名字派生：%s", kb.KnowledgeBaseId)
		}
		return
	}
	t.Fatalf("新建的量化 KB %s 没有出现在列表里", kbID)
}
