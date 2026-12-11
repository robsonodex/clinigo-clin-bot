/**
 * Clin WhatsApp Chatbot — Baileys Integration
 * 
 * Roda 24/7 dentro do servidor Railway.
 * SESSÃO ETERNA: reconecta infinitamente.
 * Só desconecta se o usuário:
 * 1. Desconectar manualmente do celular (loggedOut)
 * 2. Chamar /clin/disconnect
 */

import makeWASocket, {
  BufferJSON,
  DisconnectReason,
  fetchLatestBaileysVersion,
  fetchLatestWaWebVersion,
  makeCacheableSignalKeyStore,
  useMultiFileAuthState,
  type WASocket,
  type ConnectionState,
} from '@whiskeysockets/baileys'
import { createClient } from '@supabase/supabase-js'
import { pino } from 'pino'
import * as fs from 'fs'
import * as path from 'path'
import type { Express } from 'express'

const logger = pino({ level: 'info' }) // INFO para diagnóstico

// ========== CONFIG ==========
const CLIN_API_URL = process.env.CLIN_API_URL || 'https://clinigo.app/api/chatbot'
const CLIN_SESSION_ID = process.env.CLIN_SESSION_ID || 'de000000-0000-0000-0000-000000000001'
const AUTH_DIR = path.join(process.cwd(), '.clin-auth')

// ========== STATE ==========
let clinSocket: WASocket | null = null
let clinStatus: string = 'disconnected'
let clinQrCode: string | null = null
let clinPhoneNumber: string | null = null
let reconnectAttempt = 0
let manualDisconnect = false
let isStarting = false
let keepAliveInterval: ReturnType<typeof setInterval> | null = null
let lastConnectionError: string | null = null // Debug: último erro
let sessionGeneration = 0
let reconnectTimer: ReturnType<typeof setTimeout> | null = null
let uploadAuthTimer: ReturnType<typeof setTimeout> | null = null

const MIN_WA_WEB_VERSION: [number, number, number] = [2, 3000, 1056643362]
const WA_VERSION_CACHE_TTL_MS = 6 * 60 * 60 * 1000
let cachedWaWebVersion: [number, number, number] | null = null
let cachedWaWebVersionAt = 0
let lastResolvedWaVersion: string | null = null
let lastWaVersionSource: string | null = null

function clearReconnectTimer() {
  if (reconnectTimer) {
    clearTimeout(reconnectTimer)
    reconnectTimer = null
  }
}

function hasSavedAuthCreds(): boolean {
  try {
    const credsPath = path.join(AUTH_DIR, 'creds.json')
    if (!fs.existsSync(credsPath)) return false
    const raw = fs.readFileSync(credsPath, 'utf-8')
    const parsed = JSON.parse(raw)
    return Boolean(parsed?.me?.id)
  } catch {
    return false
  }
}

// Histórico de conversas in-memory
const conversations = new Map<string, { role: string; content: string }[]>()

// Mapa em memória LID -> Telefone Real (alimentado pelos eventos de contatos do Baileys)
const lidToPhoneMap = new Map<string, string>()

// IDs de mensagens enviadas pelo próprio bot (para distinguir resposta do bot vs resposta humana no celular)
const botSentMessageIds = new Set<string>()
function trackBotSentId(id?: string | null) {
  if (!id) return
  botSentMessageIds.add(id)
  if (botSentMessageIds.size > 500) {
    const first = botSentMessageIds.values().next().value
    if (first) botSentMessageIds.delete(first)
  }
}

function normalizeRealPhone(raw?: string | null): string | null {
  if (!raw) return null
  const base = String(raw).split('@')[0].split(':')[0]
  const digits = base.replace(/\D/g, '')
  if (digits.length === 10 || digits.length === 11) {
    const ddd = parseInt(digits.slice(0, 2), 10)
    if (ddd >= 11 && ddd <= 99) return `55${digits}`
    return null
  }
  if ((digits.length === 12 || digits.length === 13) && digits.startsWith('55')) {
    const ddd = parseInt(digits.slice(2, 4), 10)
    if (ddd >= 11 && ddd <= 99) return digits
    return null
  }
  return null
}

function registerContactMapping(contact: { id?: string | null; lid?: string | null; phoneNumber?: string | null }) {
  const realPhone =
    normalizeRealPhone(contact.phoneNumber) ||
    (contact.id && !contact.id.endsWith('@lid') ? normalizeRealPhone(contact.id) : null)
  const lidKey = contact.lid?.split('@')[0]?.split(':')[0]
    || (contact.id?.endsWith('@lid') ? contact.id.split('@')[0].split(':')[0] : null)

  if (lidKey && realPhone) {
    lidToPhoneMap.set(lidKey, realPhone)
  }
}

// Timers de inatividade por sessão (mantidos apenas para limpeza; follow-up oficial roda via pg_cron BRT no servidor)
const inactivityTimers = new Map<string, ReturnType<typeof setTimeout>>()
const inactivityTimers24h = new Map<string, ReturnType<typeof setTimeout>>()

// ========== SUPABASE ==========
function getSupabase() {
  const url = process.env.SUPABASE_URL
  const key = process.env.SUPABASE_SERVICE_ROLE_KEY
  if (!url || !key) return null
  return createClient(url, key)
}

// Helper para listar todos os arquivos de uma pasta no Supabase Storage (evita truncamento no limite padrao de 100)
async function listAllStorageFiles(
  supabase: any,
  bucket: string,
  folder: string
): Promise<{ name: string }[]> {
  const all: { name: string }[] = []
  const pageSize = 1000
  for (let offset = 0; offset < 10_000; offset += pageSize) {
    const { data, error } = await supabase.storage
      .from(bucket)
      .list(folder, { limit: pageSize, offset })
    if (error || !data || data.length === 0) break
    all.push(...data)
    if (data.length < pageSize) break
  }
  return all
}

async function runInBatches<T>(items: T[], batchSize: number, worker: (item: T) => Promise<void>) {
  for (let i = 0; i < items.length; i += batchSize) {
    await Promise.all(items.slice(i, i + batchSize).map(worker))
  }
}

// ========== SUPABASE STORAGE AUTH PERSISTENCE ==========
async function downloadAuthFromSupabase(): Promise<boolean> {
  const supabase = getSupabase()
  if (!supabase) return false

  try {
    let restoredAny = false

    if (!fs.existsSync(AUTH_DIR)) {
      fs.mkdirSync(AUTH_DIR, { recursive: true })
    }

    // 1. Restaurar pasta multi-file (clin-sales-bot-files) incluindo pre-key, session, lid-mapping, device-list e tctoken
    const files = await listAllStorageFiles(supabase, 'whatsapp-sessions', 'clin-sales-bot-files')

    if (files.length > 0) {
      const validFiles = files.filter((f) => f.name && !f.name.startsWith('.'))
      await runInBatches(validFiles, 10, async (file) => {
        const { data: fileData, error: downloadErr } = await supabase.storage
          .from('whatsapp-sessions')
          .download(`clin-sales-bot-files/${file.name}`)

        if (fileData && !downloadErr) {
          const buffer = Buffer.from(await fileData.arrayBuffer())
          fs.writeFileSync(path.join(AUTH_DIR, file.name), buffer)
        }
      })
      console.log(`[Clin] Credenciais multi-file restauradas do Supabase Storage (${validFiles.length} arquivos)`)
      restoredAny = true
    }

    // 2. Restaurar/Garantir creds.json do formato single-file (tentando pasta UUID primeiro, depois clin-sales-bot)
    let singleData: any = null
    let singleErr: any = null

    const res1 = await supabase.storage
      .from('whatsapp-sessions')
      .download(`${CLIN_SESSION_ID}/default_auth_info.json`)
    
    if (res1.data && !res1.error) {
      singleData = res1.data
    } else {
      const res2 = await supabase.storage
        .from('whatsapp-sessions')
        .download('clin-sales-bot/default_auth_info.json')
      singleData = res2.data
      singleErr = res2.error
    }

    if (singleData) {
      const text = Buffer.from(await singleData.arrayBuffer()).toString('utf-8')
      const robustReviver = (key: string, value: any) => {
        if (value && typeof value === 'object' && value.type === 'Buffer') {
          if (typeof value.data === 'string') {
            return Buffer.from(value.data, 'base64')
          }
          if (Array.isArray(value.data)) {
            return Buffer.from(value.data)
          }
        }
        return BufferJSON.reviver(key, value)
      }
      const parsed = JSON.parse(text, robustReviver)
      if (parsed && parsed.creds) {
        if (parsed.creds.me && parsed.creds.me.id) {
          parsed.creds.registered = true
        }
        fs.writeFileSync(
          path.join(AUTH_DIR, 'creds.json'),
          JSON.stringify(parsed.creds, BufferJSON.replacer, 2)
        )
        console.log(`[Clin] 📥 Credenciais restauradas do Supabase Storage (default_auth_info.json) | me:`, parsed.creds.me?.id, '| registered:', parsed.creds.registered)
        restoredAny = true
      }
    }

    return restoredAny
  } catch (err: any) {
    console.error(`[Clin] Erro ao baixar credenciais do Supabase:`, err.message)
    return false
  }
}

async function uploadAuthToSupabase() {
  const supabase = getSupabase()
  if (!supabase) return

  try {
    if (!fs.existsSync(AUTH_DIR)) return

    const credsFile = path.join(AUTH_DIR, 'creds.json')
    if (fs.existsSync(credsFile)) {
      const robustReviver = (key: string, value: any) => {
        if (value && typeof value === 'object' && value.type === 'Buffer') {
          if (typeof value.data === 'string') {
            return Buffer.from(value.data, 'base64')
          }
          if (Array.isArray(value.data)) {
            return Buffer.from(value.data)
          }
        }
        return BufferJSON.reviver(key, value)
      }
      const credsContent = fs.readFileSync(credsFile, 'utf-8')
      const credsObj = JSON.parse(credsContent, robustReviver)
      if (credsObj && credsObj.me && credsObj.me.id) {
        credsObj.registered = true
      }
      const singlePayload = JSON.stringify({ creds: credsObj, keys: {} }, BufferJSON.replacer)
      const payloadBuffer = Buffer.from(singlePayload)

      // Upload para ambas as rotas de compatibilidade (UUID e nome)
      await Promise.all([
        supabase.storage
          .from('whatsapp-sessions')
          .upload(`${CLIN_SESSION_ID}/default_auth_info.json`, payloadBuffer, {
            contentType: 'application/json',
            upsert: true
          }),
        supabase.storage
          .from('whatsapp-sessions')
          .upload('clin-sales-bot/default_auth_info.json', payloadBuffer, {
            contentType: 'application/json',
            upsert: true
          })
      ])
    }

    const files = fs.readdirSync(AUTH_DIR).filter((file) => !file.startsWith('.'))
    await runInBatches(files, 10, async (file) => {
      const filePath = path.join(AUTH_DIR, file)
      if (fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
        const content = fs.readFileSync(filePath)
        await supabase.storage
          .from('whatsapp-sessions')
          .upload(`clin-sales-bot-files/${file}`, content, { upsert: true })
      }
    })
    console.log(`[Clin] Credenciais sincronizadas com Supabase Storage (${files.length} arquivos)`)
  } catch (err: any) {
    console.error(`[Clin] Erro ao subir credenciais para Supabase:`, err.message)
  }
}

function scheduleUploadAuthToSupabase() {
  if (uploadAuthTimer) clearTimeout(uploadAuthTimer)
  uploadAuthTimer = setTimeout(() => {
    uploadAuthTimer = null
    if (!hasSavedAuthCreds()) return
    uploadAuthToSupabase().catch(() => {})
  }, 2500)
}

async function clearAuthFromSupabase() {
  if (uploadAuthTimer) {
    clearTimeout(uploadAuthTimer)
    uploadAuthTimer = null
  }
  const supabase = getSupabase()
  if (!supabase) return

  try {
    await supabase.storage
      .from('whatsapp-sessions')
      .remove([
        `${CLIN_SESSION_ID}/default_auth_info.json`,
        'clin-sales-bot/default_auth_info.json',
      ])

    const files = await listAllStorageFiles(supabase, 'whatsapp-sessions', 'clin-sales-bot-files')

    if (files.length > 0) {
      const paths = files
        .filter((f) => f.name && !f.name.startsWith('.'))
        .map((f) => `clin-sales-bot-files/${f.name}`)
      for (let i = 0; i < paths.length; i += 200) {
        await supabase.storage.from('whatsapp-sessions').remove(paths.slice(i, i + 200))
      }
    }
    console.log('[Clin] 🧹 Credenciais antigas removidas do Supabase Storage')
  } catch (err: any) {
    console.error('[Clin] Erro ao limpar credenciais no Supabase Storage:', err?.message || err)
  }
}

// ========== KEEP-ALIVE ==========
function startKeepAlive() {
  stopKeepAlive()
  keepAliveInterval = setInterval(() => {
    if (clinSocket && clinStatus === 'connected') {
      try {
        clinSocket.sendPresenceUpdate('available')
      } catch (err) {
        console.error('[Clin] KeepAlive error:', err)
      }
    }
  }, 25_000)
}

function stopKeepAlive() {
  if (keepAliveInterval) {
    clearInterval(keepAliveInterval)
    keepAliveInterval = null
  }
}

// ========== DELAY HELPER ==========
function delay(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

// ========== INATIVIDADE (GERENCIADA PELO CRON OFICIAL BRT DO SERVIDOR) ==========
function clearLocalInactivityTimers(senderJid: string) {
  if (inactivityTimers.has(senderJid)) {
    clearTimeout(inactivityTimers.get(senderJid)!)
    inactivityTimers.delete(senderJid)
  }
  if (inactivityTimers24h.has(senderJid)) {
    clearTimeout(inactivityTimers24h.get(senderJid)!)
    inactivityTimers24h.delete(senderJid)
  }
}

/**
 * Extrai o texto contido na mensagem Baileys (efêmera, botões, listas, etc)
 */
function extractMessageText(msg: any): string {
  const m = msg.message
  if (!m) return ''

  const message = m.ephemeralMessage?.message
    || m.viewOnceMessage?.message
    || m.viewOnceMessageV2?.message
    || m.documentWithCaptionMessage?.message
    || m

  return message.conversation
    || message.extendedTextMessage?.text
    || message.buttonsResponseMessage?.selectedButtonId
    || message.buttonsResponseMessage?.selectedDisplayText
    || message.listResponseMessage?.singleSelectReply?.selectedRowId
    || message.listResponseMessage?.title
    || message.templateButtonReplyMessage?.selectedId
    || message.imageMessage?.caption
    || message.videoMessage?.caption
    || ''
}

// ========== RESOLUCAO RESILIENTE DE JID / LID E ENVIO ==========
async function resolveTargetJids(socket: WASocket, rawPhoneOrJid: string): Promise<string[]> {
  const candidates: string[] = []
  const addCandidate = (jid?: string | null) => {
    if (!jid) return
    if (!candidates.includes(jid)) candidates.push(jid)
  }

  if (rawPhoneOrJid.includes('@')) {
    addCandidate(rawPhoneOrJid)
    if (rawPhoneOrJid.endsWith('@s.whatsapp.net')) {
      try {
        const lidMap = (socket as any).signalRepository?.lidMapping
        const lid = lidMap?.getLIDForPN ? await lidMap.getLIDForPN(rawPhoneOrJid) : null
        if (lid) addCandidate(lid)
      } catch { /* best effort */ }
    }
    return candidates
  }

  const cleanPhone = rawPhoneOrJid.replace(/\D/g, '')
  const fullPhone = cleanPhone.startsWith('55') ? cleanPhone : `55${cleanPhone}`
  let primaryJid = `${fullPhone}@s.whatsapp.net`

  try {
    const checkResult = await socket.onWhatsApp(fullPhone)
    const first = checkResult && checkResult.length > 0 ? checkResult[0] : null

    if (first?.exists && first.jid) {
      primaryJid = first.jid
      if ((first as any).lid) addCandidate((first as any).lid)
    } else if (fullPhone.length === 13) {
      const semNove = fullPhone.substring(0, 4) + fullPhone.substring(5)
      const checkSemNove = await socket.onWhatsApp(semNove)
      const resSemNove = checkSemNove && checkSemNove.length > 0 ? checkSemNove[0] : null
      if (resSemNove?.exists && resSemNove.jid) {
        primaryJid = resSemNove.jid
        if ((resSemNove as any).lid) addCandidate((resSemNove as any).lid)
      }
    } else if (fullPhone.length === 12) {
      const comNove = fullPhone.substring(0, 4) + '9' + fullPhone.substring(4)
      const checkComNove = await socket.onWhatsApp(comNove)
      const resComNove = checkComNove && checkComNove.length > 0 ? checkComNove[0] : null
      if (resComNove?.exists && resComNove.jid) {
        primaryJid = resComNove.jid
        if ((resComNove as any).lid) addCandidate((resComNove as any).lid)
      }
    }
  } catch (err: any) {
    console.error('[Clin] Erro ao consultar onWhatsApp, usando JID padrao:', err?.message || err)
  }

  addCandidate(primaryJid)

  try {
    const lidMap = (socket as any).signalRepository?.lidMapping
    if (lidMap?.getLIDForPN && primaryJid.endsWith('@s.whatsapp.net')) {
      const mappedLid = await lidMap.getLIDForPN(primaryJid)
      if (mappedLid) addCandidate(mappedLid)
    }
  } catch { /* best effort */ }

  return candidates
}

async function sendTextResilient(
  socket: WASocket,
  rawTarget: string,
  text: string,
  options?: { trackAsBot?: boolean }
): Promise<{ jid: string; messageId: string | null }> {
  const trackAsBot = options?.trackAsBot !== false
  const jids = await resolveTargetJids(socket, rawTarget)
  let lastError: any = null

  for (const jid of jids) {
    try {
      const sent = await socket.sendMessage(jid, { text, linkPreview: null } as any)
      const messageId = sent?.key?.id || null
      if (trackAsBot) {
        trackBotSentId(messageId)
      }
      return { jid, messageId }
    } catch (err: any) {
      lastError = err
      console.error(`[Clin] Falha no envio para ${jid}:`, err?.message || err)
    }
  }

  throw lastError || new Error('Falha ao enviar mensagem pelo WhatsApp')
}

// ========== HANDLER DE MENSAGENS ==========
async function handleIncomingMessage(
  socket: WASocket,
  senderJid: string,
  text: string,
  resolvedPhone: string | null,
  pushName: string | null
) {
  const senderKey = resolvedPhone || senderJid.split('@')[0]

  if (!conversations.has(senderKey)) {
    conversations.set(senderKey, [])
  }
  const history = conversations.get(senderKey)!
  history.push({ role: 'user', content: text })

  if (history.length > 20) {
    history.splice(0, history.length - 20)
  }

  clearLocalInactivityTimers(senderJid)

  try {
    await socket.presenceSubscribe(senderJid)
    await socket.sendPresenceUpdate('composing', senderJid)
  } catch { /* best effort */ }

  try {
    const response = await fetch(CLIN_API_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        message: text,
        sessionId: `wa-${senderKey}`,
        senderPhone: resolvedPhone || undefined,
        senderName: pushName || undefined,
        sourcePage: 'whatsapp',
        source: 'whatsapp',
      }),
    })

    if (!response.ok) throw new Error(`API retornou ${response.status}`)

    const data: any = await response.json()

    // Se sessão já foi transferida ou pausada para humano -> silenciar o bot completamente
    if (data.paused === true || (data.transfer === true && (!data.messages || data.messages.length === 0))) {
      console.log(`[Clin] Sessão pausada/transferida para humano — bot silenciado para ${senderKey}`)
      try { await socket.sendPresenceUpdate('paused', senderJid) } catch { /* */ }
      clearLocalInactivityTimers(senderJid)
      return
    }

    // Parsear array de mensagens (novo formato)
    const messages: string[] = data.messages || (data.reply ? [data.reply] : [])
    if (messages.length === 0) {
      messages.push('Desculpe, estou com uma instabilidade temporária. Tente novamente em instantes.')
    }

    // Salvar no histórico
    for (const msg of messages) {
      history.push({ role: 'assistant', content: msg })
    }

    // Enviar cada mensagem com delay rápido (300ms) entre elas
    for (let i = 0; i < messages.length; i++) {
      if (i > 0) {
        try { await socket.sendPresenceUpdate('composing', senderJid) } catch { /* */ }
        await delay(300)
      }

      try {
        const sent = await socket.sendMessage(senderJid, { text: messages[i], linkPreview: null } as any)
        trackBotSentId(sent?.key?.id)
      } catch (sendErr: any) {
        console.error(`[Clin] Falha ao enviar para JID ${senderJid}:`, sendErr?.message || sendErr)
        if (senderJid.endsWith('@lid') && resolvedPhone) {
          const fallbackJid = `${resolvedPhone}@s.whatsapp.net`
          console.log(`[Clin] Tentando fallback para JID real: ${fallbackJid}`)
          try {
            const sentFallback = await socket.sendMessage(fallbackJid, { text: messages[i], linkPreview: null } as any)
            trackBotSentId(sentFallback?.key?.id)
          } catch (err2) {
            console.error(`[Clin] Falha também no fallback ${fallbackJid}:`, err2)
          }
        }
      }
    }

    try { await socket.sendPresenceUpdate('paused', senderJid) } catch { /* */ }

    console.log(`[Clin] Respondido para ${senderKey} (${messages.length} msg${messages.length > 1 ? 's' : ''})`)

    // Se API indicou follow-up (trial), enviar após 30s
    if (data.sendFollowUp && data.followUpMessages) {
      setTimeout(async () => {
        try {
          for (let i = 0; i < data.followUpMessages.length; i++) {
            if (i > 0) await delay(1500)
            const sentFollow = await socket.sendMessage(senderJid, { text: data.followUpMessages[i], linkPreview: null } as any)
            trackBotSentId(sentFollow?.key?.id)
          }
          console.log(`[Clin] Follow-up enviado para ${senderKey}`)
        } catch (err) {
          console.error(`[Clin] Erro ao enviar follow-up:`, err)
        }
      }, 30000)
    }

    // Se transferiu, notificar o Especialista no número oficial (21) 96696-0684
    if (data.transfer) {
      clearLocalInactivityTimers(senderJid)

      try {
        const lead = data.leadToSave || {}
        const leadPhone = normalizeRealPhone(lead.telefone)
        const finalPhone = leadPhone || resolvedPhone || ''

        console.log(`[Clin] Telefone debug — lead.telefone: "${lead.telefone}", resolvedPhone: "${resolvedPhone}", finalPhone: "${finalPhone}"`)

        // Número oficial do Especialista: (21) 96696-0684 (substitui o antigo 21 96553-2247)
        const rawSpecialist = (process.env.SPECIALIST_PHONE || '5521966960684').replace(/\D/g, '')
        const specialistPhone = rawSpecialist === '5521965532247' || rawSpecialist === '21965532247'
          ? '5521966960684'
          : (rawSpecialist.startsWith('55') ? rawSpecialist : `55${rawSpecialist}`)

        let specialistText = ''
        const leadNameDisplay = lead.nome || pushName || 'Não informado'

        if (finalPhone) {
          const prefilledMsg = encodeURIComponent(
            `Olá ${lead.nome || pushName || ''}! Sou o Robson, do CliniGo. Recebi seu contato pelo nosso atendimento e estou por aqui para te ajudar.`
          )
          const waLink = `https://wa.me/${finalPhone}?text=${prefilledMsg}`

          specialistText = `*NOVO LEAD QUALIFICADO NO BOT CLIN*\n\n` +
            `*Nome:* ${leadNameDisplay}\n` +
            `*Clínica:* ${lead.clinica || 'Não informada'}\n` +
            `*Equipe:* ${lead.numProfissionais || 'A confirmar'} profissional(is)\n` +
            `*Plano Indicado:* ${lead.planoIndicado || 'A definir'}\n` +
            `*Principal Interesse:* ${lead.dorPrincipal || 'Não informado'}\n` +
            `*Telefone do Lead:* +${finalPhone}\n\n` +
            `------------------\n` +
            `*CLIQUE PARA CONVERSAR COM O LEAD:*\n` +
            `${waLink}`
        } else {
          specialistText = `*NOVO LEAD QUALIFICADO NO BOT CLIN*\n\n` +
            `*Nome:* ${leadNameDisplay}\n` +
            `*Clínica:* ${lead.clinica || 'Não informada'}\n` +
            `*Equipe:* ${lead.numProfissionais || 'A confirmar'} profissional(is)\n` +
            `*Plano Indicado:* ${lead.planoIndicado || 'A definir'}\n` +
            `*Principal Interesse:* ${lead.dorPrincipal || 'Não informado'}\n` +
            `*Telefone:* Ocultado por privacidade do WhatsApp (LID)\n\n` +
            `------------------\n` +
            `Abra a conversa diretamente no WhatsApp conectado ou no painel:\n` +
            `https://clinigo.app/system-master-hub/chatbot`
        }

        const sentSpec = await sendTextResilient(socket, specialistPhone, specialistText, { trackAsBot: true })
        console.log(`[Clin] Notificacao enviada para Especialista (${sentSpec.jid}). Telefone final: ${finalPhone || 'NENHUM'}`)
      } catch (specErr: any) {
        console.error(`[Clin] Erro ao enviar notificação para o Especialista:`, specErr?.message || specErr)
      }
    }

  } catch (err) {
    console.error(`[Clin] Erro ao chamar API:`, err)
    try { await socket.sendPresenceUpdate('paused', senderJid) } catch { /* */ }
    const sentFallback = await socket.sendMessage(senderJid, {
      text: 'Olá! Como posso te ajudar hoje?\n\n1 — O que é o CliniGo\n2 — Planos e preços\n3 — Teste grátis de 7 dias\n4 — Funcionalidades\n5 — Falar com especialista',
      linkPreview: null,
    } as any)
    trackBotSentId(sentFallback?.key?.id)
  } finally {
    try { await socket.sendPresenceUpdate('paused', senderJid) } catch { /* best effort */ }
  }
}

// ========== RESOLVER VERSÃO WA WEB (MULTI-FONTE + CACHE — EVITA 405) ==========
function compareWaVersions(a: [number, number, number], b: [number, number, number]): number {
  for (let i = 0; i < 3; i++) {
    if (a[i] !== b[i]) return a[i] - b[i]
  }
  return 0
}

function parseWaVersionString(raw?: string | null): [number, number, number] | null {
  if (!raw) return null
  const match = String(raw).match(/^(\d+)\.(\d+)\.(\d+)/)
  if (!match) return null
  return [Number(match[1]), Number(match[2]), Number(match[3])]
}

async function fetchWppConnectWaVersion(): Promise<[number, number, number] | null> {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), 7000)
  try {
    const res = await fetch(
      'https://raw.githubusercontent.com/wppconnect-team/wa-version/main/versions.json',
      {
        signal: controller.signal,
        headers: { 'User-Agent': 'clinigo-clin-bot/1.0' },
      }
    )
    clearTimeout(timer)
    if (!res.ok) return null
    const data: any = await res.json()
    const current = parseWaVersionString(data?.currentVersion)
    if (current && compareWaVersions(current, MIN_WA_WEB_VERSION) >= 0) {
      return current
    }
    if (Array.isArray(data?.versions) && data.versions.length > 0) {
      const last = parseWaVersionString(data.versions[data.versions.length - 1]?.version)
      if (last && compareWaVersions(last, MIN_WA_WEB_VERSION) >= 0) {
        return last
      }
    }
    return null
  } catch {
    clearTimeout(timer)
    return null
  }
}

async function resolveWhatsAppWebVersion(forceRefresh = false): Promise<[number, number, number]> {
  const now = Date.now()
  if (
    !forceRefresh &&
    cachedWaWebVersion &&
    now - cachedWaWebVersionAt < WA_VERSION_CACHE_TTL_MS &&
    compareWaVersions(cachedWaWebVersion, MIN_WA_WEB_VERSION) >= 0
  ) {
    lastResolvedWaVersion = cachedWaWebVersion.join('.')
    return cachedWaWebVersion
  }

  // Fonte 1: wppconnect-team/wa-version via GitHub CDN (estável em datacenters como Railway)
  const wppVer = await fetchWppConnectWaVersion()
  if (wppVer) {
    cachedWaWebVersion = wppVer
    cachedWaWebVersionAt = now
    lastResolvedWaVersion = wppVer.join('.')
    lastWaVersionSource = 'wppconnect-cdn'
    console.log(`[Clin] 🌐 Versão WA Web (wppconnect-cdn): ${lastResolvedWaVersion}`)
    return wppVer
  }

  // Fonte 2: fetchLatestWaWebVersion (somente se isLatest === true e >= piso moderno)
  try {
    const waWeb = await fetchLatestWaWebVersion({ signal: AbortSignal.timeout(7000) })
    if (
      waWeb?.isLatest === true &&
      Array.isArray(waWeb.version) &&
      waWeb.version.length === 3 &&
      compareWaVersions(waWeb.version as [number, number, number], MIN_WA_WEB_VERSION) >= 0
    ) {
      const resolved = waWeb.version as [number, number, number]
      cachedWaWebVersion = resolved
      cachedWaWebVersionAt = now
      lastResolvedWaVersion = resolved.join('.')
      lastWaVersionSource = 'wa-web-live'
      console.log(`[Clin] 🌐 Versão WA Web (wa-web-live): ${lastResolvedWaVersion}`)
      return resolved
    }
  } catch (err: any) {
    console.warn(`[Clin] ⚠️ Falha em fetchLatestWaWebVersion:`, err?.message || err)
  }

  // Fonte 3: fetchLatestBaileysVersion (somente se isLatest === true e >= piso moderno)
  try {
    const baileys = await fetchLatestBaileysVersion({ signal: AbortSignal.timeout(7000) })
    if (
      baileys?.isLatest === true &&
      Array.isArray(baileys.version) &&
      baileys.version.length === 3 &&
      compareWaVersions(baileys.version as [number, number, number], MIN_WA_WEB_VERSION) >= 0
    ) {
      const resolved = baileys.version as [number, number, number]
      cachedWaWebVersion = resolved
      cachedWaWebVersionAt = now
      lastResolvedWaVersion = resolved.join('.')
      lastWaVersionSource = 'baileys-latest'
      console.log(`[Clin] 📡 Versão WA Web (baileys-latest): ${lastResolvedWaVersion}`)
      return resolved
    }
  } catch (err: any) {
    console.warn(`[Clin] ⚠️ Falha em fetchLatestBaileysVersion:`, err?.message || err)
  }

  // Fonte 4: piso mínimo garantido (nunca cai para versão obsoleta que gera 405)
  const fallback = cachedWaWebVersion || MIN_WA_WEB_VERSION
  lastResolvedWaVersion = fallback.join('.')
  lastWaVersionSource = cachedWaWebVersion ? 'cache-fallback' : 'min-floor'
  console.log(`[Clin] 🛡️ Versão WA Web (${lastWaVersionSource}): ${lastResolvedWaVersion}`)
  return fallback
}

// ========== INICIAR SESSÃO BAILEYS (SESSÃO ETERNA) ==========
async function startClinSession(options?: { forceVersionRefresh?: boolean }) {
  if (manualDisconnect) return

  clearReconnectTimer()
  const myGen = ++sessionGeneration
  isStarting = true
  clinStatus = 'connecting'
  clinQrCode = null
  lastConnectionError = null

  // Encerrar qualquer socket anterior de forma segura antes de abrir o novo
  if (clinSocket) {
    const prevSocket = clinSocket
    clinSocket = null
    try { prevSocket.end(undefined) } catch { /* */ }
  }

  // Apenas criar o diretório se não existir — NUNCA apagar aqui
  if (!fs.existsSync(AUTH_DIR)) {
    fs.mkdirSync(AUTH_DIR, { recursive: true })
  }

  try {
    const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR)
    if (state.creds.me && state.creds.me.id) {
      state.creds.registered = true
    }
    const version = await resolveWhatsAppWebVersion(Boolean(options?.forceVersionRefresh))

    // Se outra chamada assumiu a geração enquanto buscávamos a versão, abortar silenciosamente
    if (myGen !== sessionGeneration || manualDisconnect) {
      return
    }

    console.log(`[Clin] 📡 Baileys v${version.join('.')} (gen=${myGen}) — iniciando sessão...`)

    const socket = makeWASocket({
      version,
      auth: {
        creds: state.creds,
        keys: makeCacheableSignalKeyStore(state.keys, logger as any),
      },
      logger: logger as any,
      browser: ['Ubuntu', 'Chrome', '22.0.0'],
      generateHighQualityLinkPreview: false,
      syncFullHistory: false,
      shouldSyncHistoryMessage: () => false,
      fireInitQueries: false,
      shouldIgnoreJid: (jid: string) =>
        !jid || jid.endsWith('@g.us') || jid === 'status@broadcast' || jid.endsWith('@newsletter'),
      keepAliveIntervalMs: 30_000,
      retryRequestDelayMs: 500,
      connectTimeoutMs: 120_000,
    })

    clinSocket = socket

    // ===== CONNECTION EVENTS =====
    socket.ev.on('connection.update', async (update: Partial<ConnectionState>) => {
      if (myGen !== sessionGeneration) return

      const { connection, lastDisconnect, qr } = update
      console.log(`[Clin] 🔄 connection.update (gen=${myGen}):`, JSON.stringify({ connection, qr: !!qr, hasLastDisconnect: !!lastDisconnect }))

      if (qr) {
        isStarting = false
        clinQrCode = qr
        clinStatus = 'connecting'
        lastConnectionError = null
        console.log(`[Clin] 📱 QR Code gerado (gen=${myGen}) — escaneie pelo /clin/qr`)
      }

      if (connection === 'open') {
        isStarting = false
        clinStatus = 'connected'
        clinQrCode = null
        lastConnectionError = null
        reconnectAttempt = 0
        clinPhoneNumber = socket.user?.id?.split(':')[0] || socket.user?.id?.split('@')[0] || null
        console.log(`[Clin] ✅ WhatsApp CONECTADO ETERNAMENTE (${clinPhoneNumber})`)

        startKeepAlive()
        scheduleUploadAuthToSupabase()

        const supabase = getSupabase()
        if (supabase) {
          try {
            await supabase.from('whatsapp_sessions').upsert({
              clinic_id: CLIN_SESSION_ID,
              sector: 'default',
              instance_name: 'clin-railway',
              status: 'connected',
              phone_number: clinPhoneNumber,
              connected_at: new Date().toISOString(),
              qr_code: null,
              error_message: null,
              last_health_check: new Date().toISOString(),
              updated_at: new Date().toISOString(),
            }, { onConflict: 'clinic_id' })
          } catch { /* best effort */ }
        }
      }

      if (connection === 'close') {
        if (myGen !== sessionGeneration) return

        isStarting = false
        stopKeepAlive()
        if (clinSocket === socket) {
          clinSocket = null
        }
        clinQrCode = null

        const statusCode = (lastDisconnect?.error as any)?.output?.statusCode
        const errorMessage = (lastDisconnect?.error as any)?.message || 'unknown'
        const isLoggedOut = statusCode === DisconnectReason.loggedOut || statusCode === 401 || statusCode === 403
        const isRestartRequired = statusCode === DisconnectReason.restartRequired || statusCode === 515
        const hasCreds = hasSavedAuthCreds()

        console.log(`[Clin] ⚠️ Conexão fechada (gen=${myGen}, code=${statusCode}, loggedOut=${isLoggedOut}, restartRequired=${isRestartRequired}, hasCreds=${hasCreds}, error=${errorMessage})`)

        // 1. 515 (restartRequired) — etapa normal obrigatória imediatamente após escanear o QR Code
        if (isRestartRequired) {
          lastConnectionError = null
          clinStatus = 'connecting'
          console.log('[Clin] 🔄 Pareamento concluído (515 restartRequired) — reconectando em 500ms com sessão recém-pareada...')
          clearReconnectTimer()
          reconnectTimer = setTimeout(() => {
            reconnectTimer = null
            startClinSession().catch(console.error)
          }, 500)
          return
        }

        lastConnectionError = `code=${statusCode}, msg=${errorMessage}`

        // 2. Desconexão definitiva no celular (401/403 loggedOut)
        if (isLoggedOut) {
          clinStatus = 'disconnected'
          clinPhoneNumber = null
          reconnectAttempt = 0

          if (fs.existsSync(AUTH_DIR)) {
            fs.rmSync(AUTH_DIR, { recursive: true, force: true })
          }
          await clearAuthFromSupabase()

          const supabase = getSupabase()
          if (supabase) {
            try {
              await supabase.from('whatsapp_sessions').update({
                status: 'disconnected',
                disconnected_at: new Date().toISOString(),
                qr_code: null,
                phone_number: null,
                updated_at: new Date().toISOString(),
              }).eq('clinic_id', CLIN_SESSION_ID)
            } catch { /* best effort */ }
          }

          console.log('[Clin] 🔴 Sessão revogada/loggedOut. Credenciais locais e do Storage limpas; aguardando novo QR Code.')
          return
        }

        // 3. Se deu 405, invalidar cache de versão WA Web para atualizar na próxima tentativa
        if (statusCode === 405) {
          cachedWaWebVersion = null
          cachedWaWebVersionAt = 0
        }

        // 4. Sem credenciais pareadas (ex.: QR expirou com 408 ou falhou sem ninguém escanear) -> parar limpo sem martelar WhatsApp
        if (!hasCreds && (statusCode === 408 || reconnectAttempt >= 2)) {
          clinStatus = 'disconnected'
          clinPhoneNumber = null
          reconnectAttempt = 0
          console.log(`[Clin] ⏸️ Sem sessão pareada (code=${statusCode}). Aguardando clique manual em Conectar WhatsApp.`)
          return
        }

        // 5. Limite de tentativas atingido em sessão pareada -> pausar SEM apagar AUTH_DIR
        if (reconnectAttempt >= 10) {
          clinStatus = 'disconnected'
          reconnectAttempt = 0
          console.log('[Clin] 🔴 Limite de 10 reconexões atingido. Credenciais preservadas; aguardando auto-cura do Sentinela.')
          return
        }

        // 6. Erro transitório: reconectar com backoff preservando AUTH_DIR
        reconnectAttempt++
        const backoffMs = Math.min(2000 * Math.pow(2, reconnectAttempt - 1), 30_000)
        console.log(`[Clin] 🔄 Reconexão #${reconnectAttempt} em ${backoffMs / 1000}s...`)
        clinStatus = 'connecting'
        clearReconnectTimer()
        reconnectTimer = setTimeout(() => {
          reconnectTimer = null
          startClinSession({ forceVersionRefresh: statusCode === 405 }).catch((err) => {
            console.error('[Clin] Erro na reconexão:', err)
          })
        }, backoffMs)
      }
    })

    socket.ev.on('creds.update', async () => {
      if (myGen !== sessionGeneration) return
      await saveCreds()
      if (state.creds.me && state.creds.me.id) {
        scheduleUploadAuthToSupabase()
      }
    })

    // ===== MAPEAMENTO LID -> TELEFONE REAL (CONTATOS DO BAILEYS) =====
    socket.ev.on('contacts.upsert', (contacts) => {
      for (const c of contacts) registerContactMapping(c as any)
    })
    socket.ev.on('contacts.update', (updates) => {
      for (const c of updates) registerContactMapping(c as any)
    })
    socket.ev.on('messaging-history.set', ({ contacts }) => {
      for (const c of contacts || []) registerContactMapping(c as any)
    })
    ;(socket.ev as any).on('lid-mapping.update', (mapping: { lid?: string; pn?: string }) => {
      if (mapping?.lid && mapping?.pn) {
        registerContactMapping({ lid: mapping.lid, phoneNumber: mapping.pn })
      }
    })

    // ===== LISTENER DE MENSAGENS =====
    socket.ev.on('messages.upsert', async (m) => {
      if (myGen !== sessionGeneration) return
      for (const msg of m.messages) {
        if (msg.key.remoteJid?.endsWith('@g.us')) continue
        if (msg.key.remoteJid === 'status@broadcast') continue

        // Detectar resposta humana enviada manualmente pelo celular/WhatsApp Web -> pausar bot automaticamente por 12h nessa conversa!
        if (msg.key.fromMe) {
          const msgId = msg.key.id
          if (msgId && botSentMessageIds.has(msgId)) continue
          const remoteJid = msg.key.remoteJid || ''
          const remoteDigits = remoteJid.split('@')[0].split(':')[0]
          const ownDigits = (clinPhoneNumber || '').replace(/\D/g, '')
          const ownLidDigits = (socket.user?.lid || '').split('@')[0].split(':')[0]
          if (!remoteJid || (ownDigits && remoteDigits === ownDigits) || (ownLidDigits && remoteDigits === ownLidDigits)) continue

          const mappedPhone = lidToPhoneMap.get(remoteDigits) || normalizeRealPhone(remoteJid)
          const sessionIdsToPause = Array.from(
            new Set([`wa-${remoteDigits}`, ...(mappedPhone ? [`wa-${mappedPhone}`] : [])])
          )
          const supabase = getSupabase()
          if (supabase && sessionIdsToPause.length > 0) {
            const pauseUntil = new Date(Date.now() + 12 * 60 * 60 * 1000).toISOString()
            for (const sid of sessionIdsToPause) {
              supabase
                .from('chatbot_sessions')
                .update({ bot_paused_until: pauseUntil, status: 'transferred' })
                .eq('session_id', sid)
                .then(() => {})
            }
          }
          clearLocalInactivityTimers(remoteJid)
          continue
        }

        const text = extractMessageText(msg)

        if (!text.trim()) continue

        let senderJid = msg.key.remoteJid!
        const altJid = (msg.key as any).remoteJidAlt
          || (msg.key as any).senderPn
          || (msg.key as any).participantPn
          || (msg.key as any).participantAlt
          || msg.key.participant
          || (msg as any).participant
          || (msg as any).userJid
          || null

        const rawSenderId = senderJid.split('@')[0].split(':')[0]
        let resolvedPhone: string | null =
          normalizeRealPhone(altJid) ||
          (!senderJid.endsWith('@lid') ? normalizeRealPhone(senderJid) : null) ||
          lidToPhoneMap.get(rawSenderId) ||
          null

        // Tentar resolver LID pelo repositório interno do Baileys, se existir
        if (!resolvedPhone && senderJid.endsWith('@lid')) {
          try {
            const lidMap = (socket as any).signalRepository?.lidMapping
            if (lidMap?.getPNForLID) {
              const pn = await lidMap.getPNForLID(senderJid)
              resolvedPhone = normalizeRealPhone(pn)
              if (resolvedPhone) {
                lidToPhoneMap.set(rawSenderId, resolvedPhone)
              }
            }
          } catch { /* best effort */ }
        }

        if (resolvedPhone && senderJid.endsWith('@lid')) {
          console.log(`[Clin] LID ${senderJid} resolvido para telefone real: ${resolvedPhone}`)
          lidToPhoneMap.set(rawSenderId, resolvedPhone)
        }

        const pushName = (msg.pushName || '').trim() || null
        console.log(`[Clin] Mensagem de ${resolvedPhone || rawSenderId} (${pushName || 'sem nome'}): ${text.substring(0, 50)}`)

        try {
          await handleIncomingMessage(socket, senderJid, text, resolvedPhone, pushName)
        } catch (err) {
          console.error(`[Clin] Erro ao processar:`, err)
        }
      }
    })

    console.log(`[Clin] 🤖 Listener ativado — sessão eterna habilitada`)

  } catch (err: any) {
    if (myGen !== sessionGeneration) return
    console.error('[Clin] ❌ Erro ao criar sessão:', err)
    isStarting = false
    clinStatus = 'disconnected'
    lastConnectionError = err?.message || 'Erro ao criar sessão Baileys'

    if (hasSavedAuthCreds() && reconnectAttempt < 10) {
      const backoffMs = Math.min(5000 * Math.pow(2, reconnectAttempt), 60_000)
      reconnectAttempt++
      console.log(`[Clin] 🔄 Tentando novamente em ${backoffMs / 1000}s...`)
      clearReconnectTimer()
      reconnectTimer = setTimeout(() => {
        reconnectTimer = null
        startClinSession().catch(console.error)
      }, backoffMs)
    }
  }
}

// ========== EXPRESS ROUTES ==========
export function setupClinRoutes(app: Express) {
  app.get('/clin/status', (_req, res) => {
    res.json({
      status: clinStatus,
      phone_number: clinPhoneNumber,
      connected: clinStatus === 'connected',
      conversations_active: conversations.size,
      reconnect_attempts: reconnectAttempt,
      has_saved_auth: hasSavedAuthCreds(),
      has_qr_code: !!clinQrCode,
      wa_version: lastResolvedWaVersion,
      wa_version_source: lastWaVersionSource,
      baileys_version: '7.2.1',
      last_connection_error: lastConnectionError,
      uptime: process.uptime(),
    })
  })

  app.get('/clin/qr', async (_req, res) => {
    if (clinStatus === 'connected') {
      return res.json({ status: 'connected', qr: null, phone_number: clinPhoneNumber })
    }

    // Se está "connecting" mas sem QR e sem socket (sessão travada), resetar
    if (clinStatus === 'connecting' && !clinQrCode && !clinSocket && !isStarting) {
      console.log('[Clin] ⚠️ Sessão travada em connecting sem socket — resetando...')
      clinStatus = 'disconnected'
    }

    // Iniciar sessão se necessário
    if (!clinQrCode && clinStatus !== 'connecting') {
      manualDisconnect = false
      startClinSession().catch(console.error)
    }

    // Esperar QR (até 15s)
    for (let i = 0; i < 30; i++) {
      if (clinQrCode || clinStatus === 'connected') break
      await new Promise(r => setTimeout(r, 500))
    }

    if (clinStatus === 'connected') {
      return res.json({ status: 'connected', qr: null, phone_number: clinPhoneNumber })
    }

    if (clinQrCode) {
      try {
        const QRCode = await import('qrcode')
        const qrDataUri = await QRCode.toDataURL(clinQrCode, { width: 300, margin: 2 })
        return res.json({ status: 'connecting', qr: qrDataUri, wa_version: lastResolvedWaVersion })
      } catch {
        return res.json({ status: 'connecting', qr: null, raw_qr: clinQrCode })
      }
    }

    res.json({
      status: clinStatus,
      qr: null,
      wa_version: lastResolvedWaVersion,
      last_connection_error: lastConnectionError,
    })
  })

  // Debug endpoint
  app.get('/clin/debug', (_req, res) => {
    res.json({
      status: clinStatus,
      isStarting,
      manualDisconnect,
      hasSocket: !!clinSocket,
      hasQrCode: !!clinQrCode,
      hasSavedAuth: hasSavedAuthCreds(),
      phoneNumber: clinPhoneNumber,
      reconnectAttempt,
      sessionGeneration,
      waVersion: lastResolvedWaVersion,
      waVersionSource: lastWaVersionSource,
      lastConnectionError,
      authDirExists: fs.existsSync(AUTH_DIR),
      authCredsExists: fs.existsSync(path.join(AUTH_DIR, 'creds.json')),
      uptime: process.uptime(),
    })
  })

  app.post('/clin/connect', async (req, res) => {
    manualDisconnect = false
    if (clinStatus === 'connected') {
      return res.json({ status: 'connected', phone_number: clinPhoneNumber })
    }

    const preserveAuth =
      req.query?.preserveAuth === 'true' ||
      req.body?.preserveAuth === true

    if (preserveAuth) {
      // Auto-cura do Sentinela: NUNCA interromper um QR Code/pareamento já em curso
      if (clinQrCode || isStarting) {
        return res.json({
          status: clinStatus,
          preserve_auth: true,
          skipped: true,
          reason: 'pairing_in_progress',
          message: 'Pareamento ou inicialização já em andamento; socket preservado.',
        })
      }

      if (!hasSavedAuthCreds()) {
        await downloadAuthFromSupabase()
      }

      // Se não há credenciais pareadas locais nem no Storage, não abrir loop infinito esperando QR
      if (!hasSavedAuthCreds()) {
        clinStatus = 'disconnected'
        return res.json({
          status: 'disconnected',
          preserve_auth: true,
          skipped: true,
          needs_qr: true,
          message: 'Sem credenciais salvas. Necessário escanear QR Code manualmente no painel.',
        })
      }

      reconnectAttempt = 0
      startClinSession().catch(console.error)
      return res.json({
        status: 'connecting',
        preserve_auth: true,
        message: 'Reconectando preservando credenciais.',
      })
    }

    // Reconexão manual (botão Conectar WhatsApp): limpa sessão anterior para gerar QR Code novo e limpo
    clearReconnectTimer()
    sessionGeneration++
    isStarting = false
    clinQrCode = null
    lastConnectionError = null
    if (clinSocket) {
      const oldSock = clinSocket
      clinSocket = null
      try { oldSock.end(undefined) } catch { /* */ }
    }
    if (fs.existsSync(AUTH_DIR)) {
      fs.rmSync(AUTH_DIR, { recursive: true, force: true })
    }
    reconnectAttempt = 0

    startClinSession().catch(console.error)
    res.json({
      status: 'connecting',
      preserve_auth: false,
      message: 'Iniciando sessão limpa. Acesse /clin/qr para QR Code.',
    })
  })

  // Soft-restart seguro para cron quinzenal: recicla o socket em memória SEM fazer logout e SEM apagar credenciais
  app.post('/clin/soft-restart', async (_req, res) => {
    if (clinQrCode || isStarting) {
      return res.json({
        status: clinStatus,
        skipped: true,
        reason: 'pairing_in_progress',
        message: 'Pareamento em curso; soft-restart ignorado.',
      })
    }

    if (!hasSavedAuthCreds()) {
      await downloadAuthFromSupabase()
    }

    if (!hasSavedAuthCreds()) {
      return res.json({
        status: clinStatus,
        skipped: true,
        reason: 'no_saved_auth',
        message: 'Sem credenciais salvas para reciclar.',
      })
    }

    manualDisconnect = false
    clearReconnectTimer()
    stopKeepAlive()
    sessionGeneration++
    isStarting = false
    if (clinSocket) {
      const oldSock = clinSocket
      clinSocket = null
      try { oldSock.end(undefined) } catch { /* */ }
    }
    reconnectAttempt = 0

    await new Promise((r) => setTimeout(r, 1500))
    startClinSession().catch(console.error)

    return res.json({
      status: 'connecting',
      soft_restart: true,
      message: 'Socket reciclado preservando credenciais autenticadas (sem logout).',
    })
  })

  app.post('/clin/disconnect', async (_req, res) => {
    manualDisconnect = true // Bloqueia reconexão automática
    clearReconnectTimer()
    sessionGeneration++
    stopKeepAlive()

    if (clinSocket) {
      const oldSock = clinSocket
      clinSocket = null
      try {
        await oldSock.logout()
      } catch {
        try { oldSock.end(undefined) } catch { /* */ }
      }
    }

    clinStatus = 'disconnected'
    clinPhoneNumber = null
    clinQrCode = null
    reconnectAttempt = 0
    isStarting = false
    conversations.clear()

    if (fs.existsSync(AUTH_DIR)) {
      fs.rmSync(AUTH_DIR, { recursive: true, force: true })
    }
    await clearAuthFromSupabase()

    res.json({ status: 'disconnected' })
  })

  app.post('/clin/send', async (req, res) => {
    const { to, text, pauseBot } = req.body
    if (!to || !text) {
      return res.status(400).json({ error: 'Parâmetros "to" e "text" são obrigatórios' })
    }
    if (clinStatus !== 'connected' || !clinSocket) {
      return res.status(400).json({ error: 'WhatsApp não está conectado' })
    }
    try {
      const sent = await sendTextResilient(clinSocket, String(to), String(text), {
        trackAsBot: pauseBot !== true,
      })
      console.log(`[Clin] Mensagem enviada via /clin/send para ${sent.jid}`)
      res.json({ success: true, jid: sent.jid, messageId: sent.messageId })
    } catch (err: any) {
      console.error('[Clin] Erro ao enviar mensagem manual:', err)
      res.status(500).json({ error: err.message || 'Erro ao enviar mensagem' })
    }
  })

  // ===== ENVIO DE IMAGEM =====
  app.post('/clin/send-image', async (req, res) => {
    const { to, imageBase64, caption, pauseBot } = req.body
    if (!to || !imageBase64) {
      return res.status(400).json({ error: 'Parâmetros "to" e "imageBase64" são obrigatórios' })
    }
    if (clinStatus !== 'connected' || !clinSocket) {
      return res.status(400).json({ error: 'WhatsApp não está conectado' })
    }
    try {
      const jids = await resolveTargetJids(clinSocket, String(to))
      const cleanBase64 = imageBase64.replace(/^data:image\/[a-z]+;base64,/, '').trim()
      const imageBuffer = Buffer.from(cleanBase64, 'base64')

      let sentJid = jids[0]
      let lastError: any = null
      for (const candidateJid of jids) {
        try {
          const sent = await clinSocket.sendMessage(candidateJid, {
            image: imageBuffer,
            caption: caption || '',
            mimetype: 'image/jpeg'
          })
          if (pauseBot !== true) {
            trackBotSentId(sent?.key?.id)
          }
          sentJid = candidateJid
          lastError = null
          break
        } catch (err: any) {
          lastError = err
        }
      }
      if (lastError) throw lastError

      console.log(`[Clin] Imagem enviada para ${sentJid} (${Math.round(imageBuffer.length / 1024)}KB)`)
      res.json({ success: true, jid: sentJid })
    } catch (err: any) {
      console.error('[Clin] Erro ao enviar imagem:', err)
      res.status(500).json({ error: err.message || 'Erro ao enviar imagem' })
    }
  })

  console.log(`[Clin] 📡 Rotas: /clin/status, /clin/qr, /clin/connect, /clin/soft-restart, /clin/disconnect, /clin/send, /clin/send-image`)
}

// ========== AUTO-START ==========
export async function initClin() {
  manualDisconnect = false
  console.log(`[Clin] 🚀 Inicializando bot... Baixando credenciais do Supabase Storage...`)
  await downloadAuthFromSupabase()
  if (hasSavedAuthCreds()) {
    console.log('[Clin] 🔑 Credenciais pareadas encontradas — reconectando automaticamente...')
    startClinSession().catch(console.error)
  } else {
    clinStatus = 'disconnected'
    console.log('[Clin] ⏸️ Nenhuma sessão pareada encontrada. Pronto e aguardando conexão via QR Code no painel.')
  }
}
