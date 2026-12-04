/**
 * Instances API Service
 * Handles all Evolution GO instance-related API calls
 */

import apiClient from './client';
import type { LoginCredentials } from '@/types/auth';
import type {
  Instance,
  RawInstance,
  InstancesResponse,
  CreateInstancePayload,
  ConnectionState,
  InstanceStatus,
} from '@/types/instance';

/**
 * Normalize raw instance data from Evolution GO API
 */
const normalizeInstance = (raw: RawInstance): Instance => {
  // Determine status from connected field
  const status: InstanceStatus = raw.connected ? 'open' : 'close';

  // Parse QR code if available
  let qrcode: Instance['qrcode'];
  if (raw.qrcode) {
    const parts = raw.qrcode.split('|');
    qrcode = {
      base64: parts[0] || undefined,
      code: parts[1] || undefined,
    };
  }

  return {
    id: raw.id,
    instanceName: raw.name,
    status,
    apikey: raw.token,
    owner: raw.jid ? raw.jid.split('@')[0] : '',
    profileName: raw.name,
    connected: raw.connected,
    qrcode,
    webhook: raw.webhook || undefined,
    rabbitmqEnable: raw.rabbitmqEnable || undefined,
    websocketEnable: raw.websocketEnable || undefined,
    natsEnable: raw.natsEnable || undefined,
    events: raw.events || undefined,
    disconnectReason: raw.disconnect_reason || undefined,
    createdAt: raw.createdAt,
    alwaysOnline: raw.alwaysOnline,
    rejectCall: raw.rejectCall,
    readMessages: raw.readMessages,
    ignoreGroups: raw.ignoreGroups,
    ignoreStatus: raw.ignoreStatus,
  };
};

/**
 * Fetch all instances
 * GET /instance/all
 */
export const fetchInstances = async (): Promise<Instance[]> => {
  const response = await apiClient.get<InstancesResponse>('/instance/all');
  // Normalize the instances from Evolution GO format to our format
  return response.data.data.map(normalizeInstance);
};

/**
 * Fetch a single instance by ID
 * GET /instance/info/:instanceId
 */
export const fetchInstance = async (instanceId: string): Promise<Instance> => {
  const response = await apiClient.get<{
    message: string;
    data: RawInstance;
  }>(`/instance/info/${instanceId}`);
  return normalizeInstance(response.data.data);
};

/**
 * Create a new instance
 * POST /instance/create
 */
export const createInstance = async (
  payload: CreateInstancePayload
): Promise<Instance> => {
  const response = await apiClient.post<Instance>('/instance/create', payload);
  return response.data;
};

export interface ConnectConfig {
  webhookUrl?: string;
  subscribe?: string[];
  phone?: string;
  rabbitmqEnable?: string;
  websocketEnable?: string;
  natsEnable?: string;
  alwaysOnline?: boolean;
  rejectCall?: boolean;
  readMessages?: boolean;
  ignoreGroups?: boolean;
  ignoreStatus?: boolean;
}

export interface PairConfig {
  subscribe: string[];
  phone: string;
}

export interface AdvancedSettings {
  alwaysOnline?: boolean;
  rejectCall?: boolean;
  readMessages?: boolean;
  ignoreGroups?: boolean;
  ignoreStatus?: boolean;
}

/**
 * Connect to an instance (get QR code or connection status)
 * POST /instance/connect
 * Requires instance token in apikey header
 */
export const connectInstance = async (
  instanceToken: string,
  config?: ConnectConfig
): Promise<{ jid: string; webhookUrl: string; eventString: string }> => {
  const payload = {
    webhookUrl: config?.webhookUrl || '',
    subscribe: config?.subscribe || [],
    rabbitmqEnable: config?.rabbitmqEnable || '',
    websocketEnable: config?.websocketEnable || '',
    natsEnable: config?.natsEnable || '',
  };

  const response = await apiClient.post<{
    message: string;
    data: { jid: string; webhookUrl: string; eventString: string };
  }>(
    '/instance/connect',
    payload,
    {
      headers: {
        apikey: instanceToken,
      },
    }
  );
  return response.data.data;
};

/**
 * Pair instance with phone number (get pairing code)
 * POST /instance/pair
 * Requires instance token in apikey header
 */
export const pairInstance = async (
  instanceToken: string,
  config: PairConfig
): Promise<{ pairingCode: string }> => {
  const response = await apiClient.post<{
    message: string;
    data: { PairingCode: string };
  }>(
    '/instance/pair',
    {
      subscribe: config.subscribe,
      phone: config.phone,
    },
    {
      headers: {
        apikey: instanceToken,
      },
    }
  );

  return {
    pairingCode: response.data.data.PairingCode,
  };
};

/**
 * Get advanced settings for an instance
 * GET /instance/:instanceId/advanced-settings
 * Requires instance token in apikey header
 */
export const getAdvancedSettings = async (
  instanceId: string,
  instanceToken: string
): Promise<AdvancedSettings> => {
  const response = await apiClient.get<{
    message: string;
    data: AdvancedSettings;
  }>(
    `/instance/${instanceId}/advanced-settings`,
    {
      headers: {
        apikey: instanceToken,
      },
    }
  );
  return response.data.data;
};

/**
 * Update advanced settings for an instance
 * PUT /instance/:instanceId/advanced-settings
 * Requires instance token in apikey header
 */
export const updateAdvancedSettings = async (
  instanceId: string,
  instanceToken: string,
  settings: AdvancedSettings
): Promise<void> => {
  await apiClient.put(
    `/instance/${instanceId}/advanced-settings`,
    settings,
    {
      headers: {
        apikey: instanceToken,
      },
    }
  );
};

/**
 * Get QR Code for an instance
 * GET /instance/qr
 * Requires instance token in apikey header
 */
export const getQrCode = async (
  instanceToken: string
): Promise<NonNullable<Instance['qrcode']>> => {
  const requestedAt = Date.now();
  const response = await apiClient.get<{
    message: string;
    data: {
      qrcode?: string;
      code?: string;
      Qrcode?: string;
      Code?: string;
      passkeyStage?: string;
      passkeyOpenUrl?: string;
      passkeyCode?: string;
      passkeyExpiresInMs?: number;
    };
  }>('/instance/qr', {
    headers: {
      apikey: instanceToken,
    },
  });

  const data = response.data.data;
  const remaining = data.passkeyExpiresInMs;
  const observedAt = data.passkeyStage ? Date.now() : undefined;
  const passkeyExpiresAt = observedAt !== undefined && typeof remaining === 'number' && Number.isFinite(remaining)
    ? requestedAt + Math.max(0, remaining)
    : undefined;
  return {
    base64: data.qrcode ?? data.Qrcode,
    code: data.code ?? data.Code,
    passkeyStage: data.passkeyStage,
    passkeyOpenUrl: data.passkeyOpenUrl,
    passkeyCode: data.passkeyCode,
    passkeyObservedAt: observedAt,
    passkeyExpiresAt,
  };
};

/**
 * Get connection status of an instance
 * GET /instance/status
 */
export const getConnectionState = async (): Promise<ConnectionState> => {
  const response = await apiClient.get<ConnectionState>('/instance/status');
  return response.data;
};

/**
 * Disconnect/logout an instance
 * DELETE /instance/logout
 */
export const logoutInstance = async (instanceToken: string, resetRejectedPairing = false): Promise<void> => {
  await apiClient.delete('/instance/logout', {
    params: resetRejectedPairing ? { resetRejectedPairing: true } : undefined,
    headers: {
      apikey: instanceToken,
    },
  });
};

type DeleteReceipt = {
  outcome?: string;
  unlinkPending?: boolean;
  unlinkReconciliationRequired?: boolean;
  operationId?: string;
};

export type DeletionStatus = 'completed' | 'pending' | 'reconciliation';

type DeletionResult =
  | { status: 'completed'; operationId?: string }
  | { status: 'pending' | 'reconciliation'; operationId: string };

const uuid = /^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/i;

function deleteReceiptPath(instanceId: string, operationId: string): string {
  if (!uuid.test(instanceId) || !uuid.test(operationId)) {
    throw new Error('Não foi possível identificar o recibo da exclusão.');
  }
  return `/instance/qr-delete/${instanceId}/${operationId}`;
}

export async function deleteInstance(instanceId: string, auth: LoginCredentials): Promise<DeletionResult> {
  const deletePath = `/instance/delete/${encodeURIComponent(instanceId)}`;
  const response = await apiClient.delete<{ message?: string; data?: DeleteReceipt }>(
    deletePath,
    { baseURL: auth.apiUrl, headers: { apikey: auth.apiKey }, params: { receiptLocation: 'relative' } },
  );
  if (response.status === 200 && response.data?.message === 'success') {
    const operationId = response.data.data?.operationId;
    return { status: 'completed', operationId: operationId && uuid.test(operationId) ? operationId : undefined };
  }
  if (response.status === 202 && response.data?.data?.unlinkPending === true) {
    const operationId = response.data.data.operationId ?? '';
    const path = deleteReceiptPath(instanceId, operationId);
    const location = response.headers.location;
    if (location !== undefined && location !== path) {
      const baseUrl = `${auth.apiUrl.replace(/\/+$/, '')}/`;
      const expected = new URL(path.slice(1), baseUrl);
      if (new URL(location, new URL(deletePath.slice(1), baseUrl)).href !== expected.href) {
        throw new Error('O endereço do recibo da exclusão é inválido.');
      }
    }
    return { status: response.data.data.unlinkReconciliationRequired ? 'reconciliation' : 'pending', operationId };
  }
  throw new Error('O servidor ainda não confirmou a exclusão da instância.');
}

export async function checkInstanceDeletion(
  instanceId: string,
  operationId: string,
  auth: LoginCredentials,
): Promise<DeletionStatus> {
  const response = await apiClient.get<{ data?: DeleteReceipt }>(deleteReceiptPath(instanceId, operationId), {
    baseURL: auth.apiUrl,
    headers: { apikey: auth.apiKey },
  });
  const receipt = response.data?.data;
  if (response.status === 202 && receipt?.unlinkPending === true) {
    return receipt.unlinkReconciliationRequired ? 'reconciliation' : 'pending';
  }
  if (response.status === 200 && receipt?.unlinkPending === false &&
      (receipt.outcome === 'deleted' || receipt.outcome === 'absent')) return 'completed';
  throw new Error('O recibo ainda não confirma a desvinculação do aparelho.');
}

/**
 * Reconnect an instance
 * POST /instance/reconnect
 */
export const restartInstance = async (): Promise<void> => {
  await apiClient.post('/instance/reconnect');
};

/**
 * Send a text message
 * POST /send/text
 * Requires instance token in apikey header
 */
export const sendMessage = async (
  instanceToken: string,
  payload: { number: string; text: string }
): Promise<{ message: string; data: unknown }> => {
  const response = await apiClient.post<{
    message: string;
    data: unknown;
  }>(
    '/send/text',
    payload,
    {
      headers: {
        apikey: instanceToken,
      },
    }
  );
  return response.data;
};

/**
 * Send a button message (test scenarios)
 * POST /send/button
 */
export const sendButtonMessage = async (
  instanceToken: string,
  payload: Record<string, unknown>
): Promise<{ message: string; data: unknown }> => {
  const response = await apiClient.post<{ message: string; data: unknown }>(
    '/send/button',
    payload,
    { headers: { apikey: instanceToken } }
  );
  return response.data;
};

/**
 * Send a list message (test scenarios)
 * POST /send/list
 */
export const sendListMessage = async (
  instanceToken: string,
  payload: Record<string, unknown>
): Promise<{ message: string; data: unknown }> => {
  const response = await apiClient.post<{ message: string; data: unknown }>(
    '/send/list',
    payload,
    { headers: { apikey: instanceToken } }
  );
  return response.data;
};

/**
 * Send a carousel message (test scenarios)
 * POST /send/carousel
 */
export const sendCarouselMessage = async (
  instanceToken: string,
  payload: Record<string, unknown>
): Promise<{ message: string; data: unknown }> => {
  const response = await apiClient.post<{ message: string; data: unknown }>(
    '/send/carousel',
    payload,
    { headers: { apikey: instanceToken } }
  );
  return response.data;
};

export default {
  fetchInstances,
  fetchInstance,
  createInstance,
  connectInstance,
  pairInstance,
  getAdvancedSettings,
  updateAdvancedSettings,
  getQrCode,
  getConnectionState,
  logoutInstance,
  deleteInstance,
  restartInstance,
  sendMessage,
  sendButtonMessage,
  sendListMessage,
  sendCarouselMessage,
};
