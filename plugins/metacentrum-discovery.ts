import { Model, Plugin } from "@opencode/plugin"

const PROVIDER_ID = "metacentrum"
const BASE_URL = "https://llm.ai.e-infra.cz/v1"
const REFRESH_MS = 10 * 60 * 1000

// LiteLLM /model/info entry, as exposed by Metacentrum's gateway.
type ModelInfoEntry = {
  model_name?: string
  litellm_params?: {
    extra_body?: { max_tokens?: number }
    input_cost_per_token?: number
    output_cost_per_token?: number
    cache_read_input_token_cost?: number
    cache_creation_input_token_cost?: number
  }
  model_info?: {
    context_size?: number
    capabilities?: string[]
    supports_vision?: boolean
    support_vision?: boolean
    mode?: string
    litellm_provider?: string
    blocked?: boolean
    input_cost_per_token?: number
    output_cost_per_token?: number
    cache_read_input_token_cost?: number
    cache_creation_input_token_cost?: number
  }
}

async function apiKey(ctx: any): Promise<string | undefined> {
  if (process.env.METACENTRUM_API_KEY) return process.env.METACENTRUM_API_KEY
  try {
    const connection = await ctx.integration.connection.active(PROVIDER_ID)
    if (!connection) return undefined
    const credential = await ctx.integration.connection.resolve(connection)
    if (!credential) return undefined
    if (typeof credential === "string") return credential
    return credential.type === "key" ? credential.key : undefined
  } catch {
    return undefined
  }
}

function perMillion(value: number | undefined): number {
  return typeof value === "number" && Number.isFinite(value) ? value * 1_000_000 : 0
}

function isChatModel(entry: ModelInfoEntry): boolean {
  const info = entry.model_info ?? {}
  const capabilities = info.capabilities ?? []
  const mode = info.mode ?? ""
  if (info.blocked === true) return false
  if (["embedding", "rerank", "audio_transcription", "audio_speech", "image_generation"].includes(mode)) {
    return false
  }
  // Internal routing models do not accept chat requests directly.
  if (info.litellm_provider === "auto_router" || entry.model_name?.startsWith("auto-llm")) {
    return false
  }
  return capabilities.includes("chat") || (info.context_size ?? 0) > 0
}

function toModel(entry: ModelInfoEntry): any {
  const info = entry.model_info ?? {}
  const params = entry.litellm_params ?? {}
  const capabilities = info.capabilities ?? []
  const id = entry.model_name!
  const context = Math.round(info.context_size ?? 0)
  const output = Math.round(params.extra_body?.max_tokens ?? 0)
  // LiteLLM reports vision either through the capabilities list or through
  // supports_vision/support_vision flags. The latter is the only signal set
  // for the DeepSeek variants.
  const vision =
    capabilities.includes("multimodal") ||
    info.supports_vision === true ||
    info.support_vision === true

  const model: any = {
    ...Model.Info.default(PROVIDER_ID, id),
    name: id,
    capabilities: {
      // The endpoint omits capabilities for a few reasoning variants.
      tools: capabilities.length === 0 ? true : capabilities.includes("tools"),
      input: vision ? ["text", "image"] : ["text"],
      output: ["text"],
    },
  }

  if (context > 0) {
    model.limit = { context, output: output > 0 ? output : 32_000 }
  }

  const input = perMillion(info.input_cost_per_token ?? params.input_cost_per_token)
  const outputCost = perMillion(info.output_cost_per_token ?? params.output_cost_per_token)
  if (input > 0 || outputCost > 0) {
    model.cost = [
      {
        input,
        output: outputCost,
        cache: {
          read: perMillion(info.cache_read_input_token_cost ?? params.cache_read_input_token_cost),
          write: perMillion(
            info.cache_creation_input_token_cost ?? params.cache_creation_input_token_cost,
          ),
        },
      },
    ]
  }

  return model
}

async function fetchModels(key: string | undefined): Promise<any[]> {
  const headers: Record<string, string> = { accept: "application/json" }
  if (key) {
    headers.authorization = `Bearer ${key}`
    headers["x-litellm-api-key"] = `Bearer ${key}`
  }
  const response = await fetch(`${BASE_URL}/model/info`, {
    headers,
    signal: AbortSignal.timeout(15_000),
  })
  if (!response.ok) throw new Error(`HTTP ${response.status}`)
  const body = (await response.json()) as { data?: ModelInfoEntry[] }
  const seen = new Set<string>()
  const models: any[] = []
  for (const entry of body.data ?? []) {
    const id = entry.model_name
    if (!id || seen.has(id) || !isChatModel(entry)) continue
    seen.add(id)
    models.push(toModel(entry))
  }
  return models.sort((a, b) => a.id.localeCompare(b.id))
}

export default Plugin.define({
  id: "metacentrum.discovery",
  async setup(ctx: any) {
    const state: { models: any[]; discovered: boolean } = { models: [], discovered: false }

    await ctx.model.transform((editor: any) => {
      if (!state.discovered || !editor.provider.get(PROVIDER_ID)) return
      const wanted = new Set(state.models.map((model) => model.id))
      // Metacentrum retires exact model names as models are upgraded.
      for (const model of editor.list(PROVIDER_ID)) {
        if (!wanted.has(model.id)) editor.remove(PROVIDER_ID, model.id)
      }
      for (const model of state.models) {
        editor.update(PROVIDER_ID, model.id, (draft: any) => {
          Object.assign(draft, model)
        })
      }
    })

    const publish = async (reload = true) => {
      const models = await fetchModels(await apiKey(ctx))
      if (models.length === 0) throw new Error("endpoint returned no chat models")
      const signature = JSON.stringify(models)
      const unchanged = state.discovered && signature === JSON.stringify(state.models)
      state.models = models
      state.discovered = true
      if (reload && !unchanged) await ctx.model.reload()
      console.log(`[metacentrum.discovery] published ${models.length} models`)
    }

    try {
      await publish(false)
    } catch (error) {
      console.error(`[metacentrum.discovery] initial discovery failed: ${error}`)
    }

    // Retry soon after startup: the saved API key may not be resolvable yet
    // while location plugins are still activating.
    const retry = setTimeout(() => {
      void publish().catch((error) =>
        console.error(`[metacentrum.discovery] retry failed: ${error}`),
      )
    }, 10_000)

    const timer = setInterval(() => {
      void publish().catch((error) =>
        console.error(`[metacentrum.discovery] refresh failed: ${error}`),
      )
    }, REFRESH_MS)

    return () => {
      clearTimeout(retry)
      clearInterval(timer)
    }
  },
})
