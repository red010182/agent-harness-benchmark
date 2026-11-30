// Reference-only spill policy for DSH-base (user decision 2026-11-26), replacing dsh-spill-policy.
//
// dsh's own policy keeps a head/tail preview as large as its threshold (maxInlineTokens), so a
// 20k-token threshold still sends ~80 KB of every large result to the model. The benchmark rule is
// "large results go to MinIO; the model gets only a reference", the same as deepagents' eviction and
// the offload variants. This policy spills a result above `thresholdTokens` (chars / 4, the same
// estimate as the fake LLM and bench.common.offload) through ctx.spillStore (MinIO backend in
// index.js) and replaces the model-facing content with a short preview plus the s3:// locator.
// The durable session log records the same replaced content.
import z from '@deepseek-ai/schemastery'

export const name = 'bench-spill-ref-policy'

export const Config = z.object({
  thresholdTokens: z.number().default(20000),
  previewChars: z.number().default(1500),
})

function textOf(content) {
  if (!Array.isArray(content) || content.length === 0) return undefined
  if (!content.every((b) => b && b.type === 'text' && typeof b.text === 'string')) return undefined
  return content.map((b) => b.text).join('')
}

export function apply(ctx, config) {
  ctx.on('tools/post-execute', async (exec, result, next) => {
    const decision = await next()
    if (decision.kind !== 'accept' || Object.hasOwn(decision, 'value') || result.isError) return decision
    if (exec.name === 'read' || exec.name.endsWith('__read_object')) return decision  // read-backs stay inline
    const text = textOf(decision.content ?? result.content)
    if (text === undefined || text.length / 4 <= config.thresholdTokens) return decision
    const owner = exec.agent?.session?.header?.id  // as dsh-spill-policy derives it
    try {
      if (owner === undefined) throw new Error(`no session owner for ${exec.name}`)
      const spillStore = ctx.get('spillStore')
      if (spillStore === undefined) throw new Error('no ctx.spillStore backend loaded')
      const ref = await spillStore.saveText({
        owner: { sessionId: owner },
        source: { kind: 'tool', toolName: exec.name, callId: exec.callId, label: 'result' },
        suggestedName: `${exec.name}.json`,
        content: text,
      })
      const notice = `\n\n(Omitted ${ref.bytes} bytes. Full result stored at: ${ref.locator}. ${ref.retrievalHint})`
      return { ...decision, kind: 'accept', content: [{ type: 'text', text: text.slice(0, config.previewChars) + notice }] }
    } catch (error) {
      ctx.logger.warn(`bench-spill-ref-policy: ${String(error)}; keeping the inline content`)
      return decision
    }
  }, { prepend: true })
}
