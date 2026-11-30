// MinIO (S3 API) backend for DeepSeek Harness's spill seam (`ctx.spillStore`), replacing
// dsh-spill-local for DSH-base (user decision 2026-11-26): spilled tool results go to MinIO,
// the model and the session log get only a preview plus the s3:// locator.
// Plain JS ESM so it loads without a build step; S3 SigV4 signing uses node:crypto.
import { createHash, createHmac, randomBytes } from 'node:crypto'
import z from '@deepseek-ai/schemastery'
import { SpillLocator, SpillStore } from '@deepseek-ai/dsh-spill'

const sha256hex = (s) => createHash('sha256').update(s).digest('hex')
const hmac = (k, s) => createHmac('sha256', k).update(s).digest()

function encodeKey(key) {
  return key.split('/').map((p) => encodeURIComponent(p)).join('/')
}

async function s3Put({ endpoint, accessKey, secretKey, region }, bucket, key, body) {
  const url = new URL(`${endpoint}/${bucket}/${encodeKey(key)}`)
  const now = new Date()
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '')
  const day = amzDate.slice(0, 8)
  const payloadHash = sha256hex(body)
  const headers = {
    host: url.host,
    'content-type': 'application/json',
    'x-amz-content-sha256': payloadHash,
    'x-amz-date': amzDate,
  }
  const signed = Object.keys(headers).sort()
  const canonicalHeaders = signed.map((h) => `${h}:${headers[h]}\n`).join('')
  const canonical = ['PUT', url.pathname, '', canonicalHeaders, signed.join(';'), payloadHash].join('\n')
  const scope = `${day}/${region}/s3/aws4_request`
  const toSign = ['AWS4-HMAC-SHA256', amzDate, scope, sha256hex(canonical)].join('\n')
  let k = hmac(`AWS4${secretKey}`, day)
  k = hmac(k, region); k = hmac(k, 's3'); k = hmac(k, 'aws4_request')
  const sig = createHmac('sha256', k).update(toSign).digest('hex')
  headers.authorization = `AWS4-HMAC-SHA256 Credential=${accessKey}/${scope}, SignedHeaders=${signed.join(';')}, Signature=${sig}`
  delete headers.host
  const res = await fetch(url, { method: 'PUT', headers, body })
  if (!res.ok) throw new Error(`MinIO PUT ${url.pathname} failed: ${res.status} ${await res.text()}`)
}

export default class MinioSpillStore extends SpillStore {
  static Config = z.object({
    endpoint: z.string().default('http://127.0.0.1:59000'),
    accessKey: z.string().default('bench'),
    secretKey: z.string().default('bench-secret'),
    region: z.string().default('us-east-1'),
    bucket: z.string().default('bench-offload'),
    prefix: z.string().default('dsh-spill'),
  })

  constructor(ctx, config) {
    super(ctx)
    this.config = config
    this.n = 0
  }

  async saveText(input) {
    const body = Buffer.from(input.content, 'utf8')
    const session = String(input.owner.sessionId).replace(/[^A-Za-z0-9_.-]/g, '_')
    const name = String(input.suggestedName).replace(/[^A-Za-z0-9_.-]/g, '_').slice(0, 80) || 'result.txt'
    this.n += 1
    const key = `${this.config.prefix}/${session}/${String(this.n).padStart(6, '0')}-${randomBytes(4).toString('hex')}-${name}`
    await s3Put(this.config, this.config.bucket, key, body)
    return {
      locator: SpillLocator(`s3://${this.config.bucket}/${key}`),
      bytes: body.length,
      retrievalHint: 'Read it with the read_object tool: read_object(handle=<this s3:// locator>, offset, limit).',
    }
  }
}
