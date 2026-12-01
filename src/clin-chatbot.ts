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
import pino from 'pino'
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

// ========== SUPABASE STORAGE AUTH PERSISTENCE ==========
async function downloadAuthFromSupabase(): Promise<boolean> {
  const supabase = getSupabase()
  if (!supabase) return false

  try {
    let restoredAny = false

    if (!fs.existsSync(AUTH_DIR)) {
      fs.mkdirSync(AUTH_DIR, { recursive: true })
    }

    // 1. Restaurar pasta multi-file (clin-sales-bot-files) com chaves pre-key/session
    const { data: files, error } = await supabase.storage
      .from('whatsapp-sessions')
      .list('clin-sales-bot-files')

    if (!error && files && files.length > 0) {
      for (const file of files) {
        if (file.name.startsWith('.')) continue
        const { data: fileData, error: downloadErr } = await supabase.storage
          .from('whatsapp-sessions')
          .download(`clin-sales-bot-files/${file.name}`)

        if (fileData && !downloadErr) {
          const buffer = Buffer.from(await fileData.arrayBuffer())
          fs.writeFileSync(path.join(AUTH_DIR, file.name), buffer)
        }
      }
      console.log(`[Clin] 📥 Credenciais multi-file restauradas do Supabase Storage (${files.length} arquivos)`)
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

    const files = fs.readdirSync(AUTH_DIR)
    for (const file of files) {
      if (file.startsWith('.')) continue
      const filePath = path.join(AUTH_DIR, file)
      if (fs.statSync(filePath).isFile()) {
        const content = fs.readFileSync(filePath)
        await supabase.storage
          .from('whatsapp-sessions')
          .upload(`clin-sales-bot-files/${file}`, content, { upsert: true })
      }
    }
    console.log(`[Clin] 📤 Credenciais sincronizadas com Supabase Storage`)
  } catch (err: any) {
    console.error(`[Clin] Erro ao subir credenciais para Supabase:`, err.message)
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
        const sent = await socket.sendMessage(senderJid, { text: messages[i] })
        trackBotSentId(sent?.key?.id)
      } catch (sendErr: any) {
        console.error(`[Clin] Falha ao enviar para JID ${senderJid}:`, sendErr?.message || sendErr)
        if (senderJid.endsWith('@lid') && resolvedPhone) {
          const fallbackJid = `${resolvedPhone}@s.whatsapp.net`
          console.log(`[Clin] Tentando fallback para JID real: ${fallbackJid}`)
          try {
            const sentFallback = await socket.sendMessage(fallbackJid, { text: messages[i] })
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
            const sentFollow = await socket.sendMessage(senderJid, { text: data.followUpMessages[i] })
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
        const specialistJid = `${specialistPhone}@s.whatsapp.net`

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

        const sentAlert = await socket.sendMessage(specialistJid, { text: specialistText })
        trackBotSentId(sentAlert?.key?.id)
        console.log(`[Clin] Notificação enviada para Especialista (${specialistPhone}). Telefone final: ${finalPhone || 'NENHUM'}`)
      } catch (specErr: any) {
        console.error(`[Clin] Erro ao enviar notificação para o Especialista:`, specErr?.message || specErr)
      }
    }

  } catch (err) {
    console.error(`[Clin] Erro ao chamar API:`, err)
    try { await socket.sendPresenceUpdate('paused', senderJid) } catch { /* */ }
    const sentFallback = await socket.sendMessage(senderJid, {
      text: 'Olá! Como posso te ajudar hoje?\n\n1 — O que é o CliniGo\n2 — Planos e preços\n3 — Teste grátis de 7 dias\n4 — Funcionalidades\n5 — Falar com especialista'
    })
    trackBotSentId(sentFallback?.key?.id)
  } finally {
    try { await socket.sendPresenceUpdate('paused', senderJid) } catch { /* best effort */ }
  }
}

// ========== RESOLVER VERSÃO WA WEB (EVITA 405 CONNECTION FAILURE) ==========
async function resolveWhatsAppWebVersion(): Promise<[number, number, number]> {
  try {
    const waWeb = await fetchLatestWaWebVersion({})
    if (waWeb?.version && Array.isArray(waWeb.version) && waWeb.version.length === 3) {
      console.log(`[Clin] 🌐 Versão WA Web ao vivo: ${waWeb.version.join('.')} (isLatest=${waWeb.isLatest})`)
      return waWeb.version
    }
  } catch (err: any) {
    console.warn(`[Clin] ⚠️ Falha ao buscar versão WA Web ao vivo, usando fallback Baileys:`, err?.message || err)
  }
  const { version } = await fetchLatestBaileysVersion()
  console.log(`[Clin] 📡 Versão fallback Baileys: ${version.join('.')}`)
  return version
}

// ========== INICIAR SESSÃO BAILEYS (SESSÃO ETERNA) ==========
async function startClinSession() {
  if (isStarting) return
  if (manualDisconnect) return

  isStarting = true
  clinStatus = 'connecting'
  clinQrCode = null
  lastConnectionError = null

  // Apenas criar o diretório se não existir — NUNCA apagar aqui
  // (apagar só no /clin/connect explícito ou loggedOut)
  if (!fs.existsSync(AUTH_DIR)) {
    fs.mkdirSync(AUTH_DIR, { recursive: true })
  }

  try {
    const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR)
    if (state.creds.me && state.creds.me.id) {
      state.creds.registered = true
    }
    const version = await resolveWhatsAppWebVersion()
    console.log(`[Clin] 📡 Baileys v${version.join('.')} — iniciando sessão...`)

    const socket = makeWASocket({
      version,
      auth: {
        creds: state.creds,
        keys: makeCacheableSignalKeyStore(state.keys, logger as any),
      },
      logger: logger as any,
      printQRInTerminal: true,
      browser: ['Ubuntu', 'Chrome', '22.0.0'],
      generateHighQualityLinkPreview: false,
      syncFullHistory: false,
      keepAliveIntervalMs: 30_000,
      retryRequestDelayMs: 500,
      connectTimeoutMs: 120_000,
    })

    clinSocket = socket

    // ===== CONNECTION EVENTS =====
    socket.ev.on('connection.update', async (update: Partial<ConnectionState>) => {
      const { connection, lastDisconnect, qr } = update
      console.log(`[Clin] 🔄 connection.update:`, JSON.stringify({ connection, qr: !!qr, hasLastDisconnect: !!lastDisconnect }))

      if (qr) {
        clinQrCode = qr
        clinStatus = 'connecting'
        console.log(`[Clin] 📱 QR Code gerado — escaneie pelo /clin/qr`)
      }

      if (connection === 'open') {
        isStarting = false // Libertar guard
        clinStatus = 'connected'
        clinQrCode = null
        reconnectAttempt = 0 // Reset do contador
        clinPhoneNumber = socket.user?.id?.split(':')[0] || socket.user?.id?.split('@')[0] || null
        console.log(`[Clin] ✅ WhatsApp CONECTADO ETERNAMENTE (${clinPhoneNumber})`)

        // Iniciar keep-alive
        startKeepAlive()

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
        isStarting = false // Libertar guard para permitir reconexão
        stopKeepAlive()
        clinSocket = null
        clinQrCode = null

        const statusCode = (lastDisconnect?.error as any)?.output?.statusCode
        const errorMessage = (lastDisconnect?.error as any)?.message || 'unknown'
        const isLoggedOut = statusCode === DisconnectReason.loggedOut
        lastConnectionError = `code=${statusCode}, msg=${errorMessage}`

        // 408 = QR refs attempts ended (QR expirou sem escanear ou sessão inválida)
        // 401 = Unauthorized (credenciais inválidas)
        // 440 = Session replaced
        const isSessionInvalid = statusCode === 408 || statusCode === 401 || statusCode === 440

        console.log(`[Clin] ⚠️ Conexão fechada (code=${statusCode}, loggedOut=${isLoggedOut}, sessionInvalid=${isSessionInvalid}, error=${errorMessage})`)

        if (isLoggedOut || isSessionInvalid) {
          // Sessão morreu: loggedOut pelo celular, QR expirou, ou auth inválido
          // Limpar tudo e aguardar novo /clin/connect
          clinStatus = 'disconnected'
          clinPhoneNumber = null
          reconnectAttempt = 0

          if (fs.existsSync(AUTH_DIR)) {
            fs.rmSync(AUTH_DIR, { recursive: true, force: true })
          }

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

          console.log(`[Clin] 🔴 Sessão encerrada (${isLoggedOut ? 'loggedOut' : 'sessão inválida'}). Escaneie novamente via /clin/qr.`)
        } else if (reconnectAttempt >= 10) {
          // Limite de reconexão atingido — parar para evitar loop infinito
          clinStatus = 'disconnected'
          reconnectAttempt = 0
          
          if (fs.existsSync(AUTH_DIR)) {
            fs.rmSync(AUTH_DIR, { recursive: true, force: true })
          }
          
          console.log(`[Clin] 🔴 Limite de reconexão atingido. Limpando auth. Reconecte via /clin/connect.`)
        } else {
          // Erro temporário: reconecta com backoff
          reconnectAttempt++
          // Backoff: 2s, 4s, 8s, 16s, 30s (max 30s entre tentativas)
          const delay = Math.min(2000 * Math.pow(2, reconnectAttempt - 1), 30_000)
          
          console.log(`[Clin] 🔄 Reconexão #${reconnectAttempt} em ${delay / 1000}s...`)
          
          clinStatus = 'connecting'
          setTimeout(() => {
            startClinSession().catch((err) => {
              console.error('[Clin] Erro na reconexão:', err)
              // Mesmo com erro, tenta de novo
              setTimeout(() => startClinSession().catch(console.error), 10_000)
            })
          }, delay)
        }
      }
    })

    socket.ev.on('creds.update', async () => {
      await saveCreds()
      uploadAuthToSupabase().catch(() => {})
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

    // ===== LISTENER DE MENSAGENS =====
    socket.ev.on('messages.upsert', async (m) => {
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
          if (!remoteJid || (ownDigits && remoteDigits === ownDigits)) continue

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

  } catch (err) {
    console.error('[Clin] ❌ Erro ao criar sessão:', err)
    clinStatus = 'disconnected'
    
    // Reconectar mesmo quando o startClinSession dá erro
    const delay = Math.min(5000 * Math.pow(2, reconnectAttempt), 60_000)
    reconnectAttempt++
    console.log(`[Clin] 🔄 Tentando novamente em ${delay / 1000}s...`)
    setTimeout(() => startClinSession().catch(console.error), delay)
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
      last_connection_error: lastConnectionError,
      uptime: process.uptime(),
    })
  })

  app.get('/clin/qr', async (_req, res) => {
    if (clinStatus === 'connected') {
      return res.json({ status: 'connected', qr: null, phone_number: clinPhoneNumber })
    }

    // Se está "connecting" mas sem QR e sem socket (sessão travada pós-redeploy), resetar
    if (clinStatus === 'connecting' && !clinQrCode && !clinSocket) {
      console.log('[Clin] ⚠️ Sessão travada em connecting sem socket — resetando...')
      isStarting = false
      clinStatus = 'disconnected'
    }

    // Iniciar sessão se necessário
    if (!clinQrCode && clinStatus !== 'connecting') {
      manualDisconnect = false
      isStarting = false // Garantir que não está travado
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
        return res.json({ status: 'connecting', qr: qrDataUri })
      } catch {
        return res.json({ status: 'connecting', qr: null, raw_qr: clinQrCode })
      }
    }

    res.json({ status: clinStatus, qr: null, last_connection_error: lastConnectionError })
  })

  // Debug endpoint
  app.get('/clin/debug', (_req, res) => {
    res.json({
      status: clinStatus,
      isStarting,
      manualDisconnect,
      hasSocket: !!clinSocket,
      hasQrCode: !!clinQrCode,
      phoneNumber: clinPhoneNumber,
      reconnectAttempt,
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

    isStarting = false
    if (clinSocket) {
      try { clinSocket.end(undefined) } catch { /* */ }
      clinSocket = null
    }

    if (preserveAuth) {
      if (!fs.existsSync(path.join(AUTH_DIR, 'creds.json'))) {
        await downloadAuthFromSupabase()
      }
    } else {
      // Limpar sessão anterior para forçar novo QR limpo
      if (fs.existsSync(AUTH_DIR)) {
        fs.rmSync(AUTH_DIR, { recursive: true, force: true })
      }
    }
    reconnectAttempt = 0

    startClinSession().catch(console.error)
    res.json({
      status: 'connecting',
      preserve_auth: preserveAuth,
      message: preserveAuth
        ? 'Reconectando preservando credenciais.'
        : 'Iniciando. Acesse /clin/qr para QR Code.',
    })
  })

  app.post('/clin/disconnect', async (_req, res) => {
    manualDisconnect = true // Bloqueia reconexão automática
    stopKeepAlive()

    if (clinSocket) {
      try {
        await clinSocket.logout()
      } catch {
        try { clinSocket.end(undefined) } catch { /* */ }
      }
    }

    clinSocket = null
    clinStatus = 'disconnected'
    clinPhoneNumber = null
    clinQrCode = null
    reconnectAttempt = 0
    conversations.clear()

    if (fs.existsSync(AUTH_DIR)) {
      fs.rmSync(AUTH_DIR, { recursive: true, force: true })
    }

    res.json({ status: 'disconnected' })
  })

  app.post('/clin/send', async (req, res) => {
    const { to, text } = req.body
    if (!to || !text) {
      return res.status(400).json({ error: 'Parâmetros "to" e "text" são obrigatórios' })
    }
    if (clinStatus !== 'connected' || !clinSocket) {
      return res.status(400).json({ error: 'WhatsApp não está conectado' })
    }
    try {
      // Limpar número para conter apenas dígitos
      const cleanPhone = to.replace(/\D/g, '')
      const fullPhone = cleanPhone.startsWith('55') ? cleanPhone : `55${cleanPhone}`
      let formattedJid = `${fullPhone}@s.whatsapp.net`

      // 🔍 Validar e corrigir nono dígito usando onWhatsApp do Baileys
      try {
        const checkResult = await clinSocket.onWhatsApp(fullPhone)
        const result = checkResult && checkResult.length > 0 ? checkResult[0] : null
        
        if (result?.exists) {
          formattedJid = result.jid
          console.log(`[Clin] 🔍 onWhatsApp encontrou JID exato: ${formattedJid}`)
        } else if (fullPhone.length === 13) {
          // Tentar sem o 9 (muito comum no Brasil em DDDs fora de SP/RJ)
          const semNove = fullPhone.substring(0, 4) + fullPhone.substring(5)
          const checkSemNove = await clinSocket.onWhatsApp(semNove)
          const resSemNove = checkSemNove && checkSemNove.length > 0 ? checkSemNove[0] : null
          
          if (resSemNove?.exists) {
            formattedJid = resSemNove.jid
            console.log(`[Clin] 🔄 Número corrigido automaticamente (removido 9): ${semNove} -> JID: ${formattedJid}`)
          } else {
            console.log(`[Clin] ⚠️ Número ${fullPhone} não foi encontrado pelo Meta, trying default.`)
          }
        } else if (fullPhone.length === 12) {
          // Tentar com o 9
          const comNove = fullPhone.substring(0, 4) + '9' + fullPhone.substring(4)
          const checkComNove = await clinSocket.onWhatsApp(comNove)
          const resComNove = checkComNove && checkComNove.length > 0 ? checkComNove[0] : null
          
          if (resComNove?.exists) {
            formattedJid = resComNove.jid
            console.log(`[Clin] 🔄 Número corrigido automaticamente (adicionado 9): ${comNove} -> JID: ${formattedJid}`)
          } else {
            console.log(`[Clin] ⚠️ Número ${fullPhone} não foi encontrado pelo Meta, trying default.`)
          }
        }
      } catch (err: any) {
        console.error('[Clin] Erro ao consultar onWhatsApp, usando JID padrão:', err.message)
      }
      
      await clinSocket.sendMessage(formattedJid, { text })
      console.log(`[Clin] 🚀 Mensagem enviada manualmente para ${formattedJid}: ${text.substring(0, 50)}`)
      res.json({ success: true })
    } catch (err: any) {
      console.error('[Clin] Erro ao enviar mensagem manual:', err)
      res.status(500).json({ error: err.message || 'Erro ao enviar mensagem' })
    }
  })

  // ===== ENVIO DE IMAGEM =====
  app.post('/clin/send-image', async (req, res) => {
    const { to, imageBase64, caption } = req.body
    if (!to || !imageBase64) {
      return res.status(400).json({ error: 'Parâmetros "to" e "imageBase64" são obrigatórios' })
    }
    if (clinStatus !== 'connected' || !clinSocket) {
      return res.status(400).json({ error: 'WhatsApp não está conectado' })
    }
    try {
      // Limpar número para conter apenas dígitos
      const cleanPhone = to.replace(/\D/g, '')
      const fullPhone = cleanPhone.startsWith('55') ? cleanPhone : `55${cleanPhone}`
      let formattedJid = `${fullPhone}@s.whatsapp.net`

      // Validar e corrigir nono dígito usando onWhatsApp do Baileys
      try {
        const checkResult = await clinSocket.onWhatsApp(fullPhone)
        const result = checkResult && checkResult.length > 0 ? checkResult[0] : null
        
        if (result?.exists) {
          formattedJid = result.jid
          console.log(`[Clin] 🔍 onWhatsApp encontrou JID exato: ${formattedJid}`)
        } else if (fullPhone.length === 13) {
          const semNove = fullPhone.substring(0, 4) + fullPhone.substring(5)
          const checkSemNove = await clinSocket.onWhatsApp(semNove)
          const resSemNove = checkSemNove && checkSemNove.length > 0 ? checkSemNove[0] : null
          
          if (resSemNove?.exists) {
            formattedJid = resSemNove.jid
            console.log(`[Clin] 🔄 Número corrigido (removido 9): ${semNove} -> JID: ${formattedJid}`)
          }
        } else if (fullPhone.length === 12) {
          const comNove = fullPhone.substring(0, 4) + '9' + fullPhone.substring(4)
          const checkComNove = await clinSocket.onWhatsApp(comNove)
          const resComNove = checkComNove && checkComNove.length > 0 ? checkComNove[0] : null
          
          if (resComNove?.exists) {
            formattedJid = resComNove.jid
            console.log(`[Clin] 🔄 Número corrigido (adicionado 9): ${comNove} -> JID: ${formattedJid}`)
          }
        }
      } catch (err: any) {
        console.error('[Clin] Erro ao consultar onWhatsApp, usando JID padrão:', err.message)
      }

      // Higienizar a string base64 contra prefixos data-URI ou espaços em branco
      const cleanBase64 = imageBase64.replace(/^data:image\/[a-z]+;base64,/, '').trim()
      const imageBuffer = Buffer.from(cleanBase64, 'base64')
      
      await clinSocket.sendMessage(formattedJid, {
        image: imageBuffer,
        caption: caption || '',
        mimetype: 'image/jpeg'
      })

      console.log(`[Clin] 🖼️ Imagem enviada para ${formattedJid} (${Math.round(imageBuffer.length / 1024)}KB)`)
      res.json({ success: true })
    } catch (err: any) {
      console.error('[Clin] Erro ao enviar imagem:', err)
      res.status(500).json({ error: err.message || 'Erro ao enviar imagem' })
    }
  })

  console.log(`[Clin] 📡 Rotas: /clin/status, /clin/qr, /clin/connect, /clin/disconnect, /clin/send, /clin/send-image`)
}

// ========== AUTO-START ==========
export async function initClin() {
  manualDisconnect = false
  console.log(`[Clin] 🚀 Inicializando bot... Baixando credenciais do Supabase Storage...`)
  await downloadAuthFromSupabase()
  startClinSession().catch(console.error)
}
