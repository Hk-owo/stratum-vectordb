// Package corpus supplies deterministic mixed-language documents for load tests.
package corpus

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/brianvoe/gofakeit/v6"
)

// Document varies length around target, with the same mean over each four IDs.
// Each version has its own seed so append workloads actually add new vectors.
func Document(version, id, target int) string {
	f := gofakeit.NewUnlocked(20261229 + (int64(version) << 32) + int64(id))
	size := target * []int{50, 125, 150, 75}[id%4] / 100
	var b strings.Builder
	fmt.Fprintf(&b, "记录 %d-%d | %s | %s\n", version, id, f.Company(), f.City())
	n := utf8.RuneCountInString(b.String())
	for n < size {
		var line string
		switch id % 5 {
		case 0:
			line = fmt.Sprintf("工单 #%d：%s 反馈 %s %s 连接超时，影响 %d 个实例。负责人 %s，建议回退到 %s。", f.Number(1000, 99999), f.Name(), f.AppName(), f.AppVersion(), f.Number(1, 90), f.JobTitle(), f.AppVersion())
		case 1:
			line = fmt.Sprintf("## %s SDK %s\nGET https://%s/v%d/items/%d → HTTP %d, latency=%dms", f.ProgrammingLanguage(), f.AppVersion(), f.DomainName(), f.Number(1, 5), f.Number(1, 9999), f.HTTPStatusCode(), f.Number(1, 2500))
		case 2:
			line = fmt.Sprintf("| %s | %s | 库存 %d 件 | 单价 %d 元 |", f.ProductName(), f.City(), f.Number(0, 300), f.Number(10, 10000))
		case 3:
			line = fmt.Sprintf("Q: How does %s handle %s?\nA: %s", f.AppName(), f.HackerNoun(), f.Sentence(f.Number(8, 22)))
		default:
			line = fmt.Sprintf("%s 发布记录：%s 从 %s 升级到 %s。灰度覆盖 %d%%，观测 %d 分钟后错误率为 0.%02d%%。", f.City(), f.AppName(), f.AppVersion(), f.AppVersion(), f.Number(1, 100), f.Number(5, 60), f.Number(0, 99))
		}
		b.WriteString(line)
		b.WriteByte('\n')
		n += utf8.RuneCountInString(line) + 1
	}
	return string([]rune(b.String())[:size])
}
