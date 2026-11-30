import { create } from 'zustand';
import { checkInstanceDeletion, deleteInstance, type DeletionStatus } from '@/services/api/instances';
import useAuthStore from '@/store/authStore';
import type { LoginCredentials } from '@/types/auth';
import type { Instance } from '@/types/instance';

export interface PendingDeletion {
  apiUrl: string;
  instanceId: string;
  instanceName: string;
  operationId?: string;
  reconciliationRequired?: boolean;
}

interface InstanceDeletionStore {
  pending: PendingDeletion[];
  requestDeletion: (instance: Pick<Instance, 'id' | 'instanceName'>) => Promise<DeletionStatus>;
  checkDeletion: (receipt: PendingDeletion) => Promise<DeletionStatus>;
}

const receiptPrefix = 'evolution-instance-deletion:';
const completionPrefix = 'evolution-instance-deletion-completed:';

function receiptAddress(receipt: PendingDeletion) {
  return `${encodeURIComponent(receipt.apiUrl)}:${encodeURIComponent(receipt.instanceId)}`;
}

function receiptKey(receipt: PendingDeletion) {
  return receiptPrefix + receiptAddress(receipt);
}

function completionKey(receipt: PendingDeletion) {
  return `${completionPrefix}${receiptAddress(receipt)}:${encodeURIComponent(receipt.operationId ?? '')}`;
}

function deletionConfirmed(receipt: PendingDeletion): boolean {
  try {
    return !!receipt.operationId && localStorage.getItem(completionKey(receipt)) !== null;
  } catch {
    return false;
  }
}

function readReceipt(key: string): PendingDeletion | undefined {
  try {
    const value = localStorage.getItem(key);
    if (value === null) return;
    const entry = JSON.parse(value) as Partial<PendingDeletion> | null;
    if (typeof entry?.apiUrl !== 'string' || typeof entry.instanceId !== 'string' || typeof entry.instanceName !== 'string') return;
    const receipt = {
      apiUrl: entry.apiUrl,
      instanceId: entry.instanceId,
      instanceName: entry.instanceName,
      operationId: typeof entry.operationId === 'string' ? entry.operationId : undefined,
      reconciliationRequired: entry.reconciliationRequired === true,
    };
    if (receiptKey(receipt) === key) return receipt;
  } catch {
    return;
  }
}

function readPendingDeletions(): PendingDeletion[] {
  try {
    const receipts: PendingDeletion[] = [];
    for (const key of Object.keys(localStorage)) {
      if (!key.startsWith(receiptPrefix)) continue;
      const receipt = readReceipt(key);
      if (receipt && !deletionConfirmed(receipt)) receipts.push(receipt);
    }
    return receipts;
  } catch {
    return [];
  }
}

const useInstanceDeletionStore = create<InstanceDeletionStore>()((set, get) => {
  function removeCompleted(receipt: PendingDeletion) {
    const key = receiptKey(receipt);
    try {
      if (receipt.operationId) localStorage.setItem(completionKey(receipt), '1');
      const stored = readReceipt(key);
      if (!stored?.operationId || stored.operationId === receipt.operationId) localStorage.removeItem(key);
    } catch {
      // The operation is confirmed even if the browser cannot save that fact.
    }
    set(({ pending }) => ({
      pending: pending.filter((item) => receiptKey(item) !== key ||
        (!!item.operationId && item.operationId !== receipt.operationId)),
    }));
  }

  function remember(receipt: PendingDeletion, requireStorage = false): boolean {
    if (deletionConfirmed(receipt)) return false;
    const key = receiptKey(receipt);
    try {
      localStorage.setItem(key, JSON.stringify(receipt));
    } catch {
      if (requireStorage) throw new Error('Não foi possível salvar o acompanhamento da exclusão neste navegador.');
      // The saved attempt can still recover the receipt if the update cannot be stored.
    }
    // A second tab may confirm this operation while its pending response is in flight.
    if (deletionConfirmed(receipt)) {
      removeCompleted(receipt);
      return false;
    }
    set(({ pending }) => ({ pending: [...pending.filter((item) => receiptKey(item) !== key), receipt] }));
    return true;
  }

  async function submit(attempt: PendingDeletion, auth: LoginCredentials): Promise<DeletionStatus> {
    const result = await deleteInstance(attempt.instanceId, auth);
    if (result.status === 'completed') {
      removeCompleted({ ...attempt, operationId: result.operationId ?? attempt.operationId });
      return 'completed';
    }
    return remember({ ...attempt, operationId: result.operationId, reconciliationRequired: result.status === 'reconciliation' })
      ? result.status
      : 'completed';
  }

  return {
    pending: readPendingDeletions(),
    requestDeletion: async (instance) => {
      const auth = useAuthStore.getState();
      const attempt = { apiUrl: auth.apiUrl, instanceId: instance.id, instanceName: instance.instanceName };
      const key = receiptKey(attempt);
      const existing = readReceipt(key) ?? get().pending.find((item) => receiptKey(item) === key);
      if (existing?.operationId && !deletionConfirmed(existing)) {
        return existing.reconciliationRequired ? 'reconciliation' : 'pending';
      }
      remember(attempt, true);
      return submit(attempt, auth);
    },
    checkDeletion: async (receipt) => {
      const auth = useAuthStore.getState();
      if (receipt.apiUrl !== auth.apiUrl) throw new Error('O recibo pertence a outro servidor.');
      if (!receipt.operationId) return submit(receipt, auth);

      const status = await checkInstanceDeletion(receipt.instanceId, receipt.operationId, auth);
      if (status === 'completed') {
        removeCompleted(receipt);
        return status;
      }
      return remember({ ...receipt, reconciliationRequired: status === 'reconciliation' }) ? status : 'completed';
    },
  };
});

if (typeof window !== 'undefined') {
  window.addEventListener('storage', (event) => {
    if (event.storageArea !== localStorage) return;
    const key = event.key;
    if (key === null) {
      useInstanceDeletionStore.setState({ pending: readPendingDeletions() });
      return;
    }
    if (key.startsWith(completionPrefix) && event.newValue !== null) {
      useInstanceDeletionStore.setState(({ pending }) => ({ pending: pending.filter((item) => completionKey(item) !== key) }));
      return;
    }
    if (!key.startsWith(receiptPrefix)) return;
    const receipt = readReceipt(key);
    useInstanceDeletionStore.setState(({ pending }) => {
      const remaining = pending.filter((item) => receiptKey(item) !== key);
      return { pending: receipt && !deletionConfirmed(receipt) ? [...remaining, receipt] : remaining };
    });
  });
}

export default useInstanceDeletionStore;
