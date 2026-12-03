import { create } from 'zustand';
import { checkInstanceDeletion, deleteInstance, type DeletionStatus } from '@/services/api/instances';
import useAuthStore from '@/store/authStore';
import type { LoginCredentials } from '@/types/auth';
import type { Instance } from '@/types/instance';

export interface PendingDeletion {
  apiUrl: string;
  instanceId: string;
  instanceName: string;
  startedAt: number;
  submissionId: string;
  ambiguous?: boolean;
  operationId?: string;
  reconciliationRequired?: boolean;
}

interface InstanceDeletionStore {
  pending: PendingDeletion[];
  requestDeletion: (instance: Pick<Instance, 'id' | 'instanceName'>) => Promise<DeletionStatus>;
  checkDeletion: (receipt: PendingDeletion) => Promise<DeletionStatus>;
  dismissUnconfirmedDeletion: (receipt: PendingDeletion) => void;
}

const receiptPrefix = 'evolution-instance-deletion:';
const completionPrefix = 'evolution-instance-deletion-completed:';
const storedDismissals: unknown = typeof window === 'undefined' ? undefined : history.state?.hiddenDeletions;
const dismissedInThisTab = new Set<string>(Array.isArray(storedDismissals)
  ? storedDismissals.filter((key): key is string => typeof key === 'string')
  : []);

function receiptAddress(receipt: PendingDeletion) {
  return `${encodeURIComponent(receipt.apiUrl)}:${encodeURIComponent(receipt.instanceId)}`;
}

function receiptKey(receipt: PendingDeletion) {
  return `${receiptPrefix}${receiptAddress(receipt)}:${receipt.submissionId}`;
}

export function rememberDeletionDismissals() {
  try {
    if (!dismissedInThisTab.size && !history.state?.hiddenDeletions) return;
    // History state belongs to this entry and survives reload. Unlike session
    // storage it is not copied to a popup opened at the same URL.
    history.replaceState({ ...history.state, hiddenDeletions: [...dismissedInThisTab] }, '');
  } catch {
    // The current document can still hide the attempt.
  }
}

function isDismissed(receipt: PendingDeletion) {
  return !receipt.operationId && dismissedInThisTab.has(receiptKey(receipt));
}

function completionKey(receipt: PendingDeletion) {
  return `${completionPrefix}${receiptAddress(receipt)}:${encodeURIComponent(receipt.operationId ?? '')}`;
}

function newSubmission() {
  return {
    startedAt: Date.now(),
    submissionId: crypto.getRandomValues(new Uint32Array(4)).join('-'),
    ambiguous: false,
  };
}

function matchingCompletion(receipt: PendingDeletion): number | undefined {
  if (!receipt.operationId) return;
  try {
    const completedAt = Number(localStorage.getItem(completionKey(receipt)));
    if (Number.isFinite(completedAt) && completedAt >= receipt.startedAt) return completedAt;
  } catch {
    return;
  }
}

function decodeReceipt(key: string, value: string | null): PendingDeletion | undefined {
  try {
    if (value === null) return;
    const entry = JSON.parse(value) as Partial<PendingDeletion> | null;
    if (typeof entry?.apiUrl !== 'string' || typeof entry.instanceId !== 'string' || typeof entry.instanceName !== 'string' ||
        typeof entry.startedAt !== 'number' || !Number.isFinite(entry.startedAt) || entry.startedAt <= 0 ||
        typeof entry.submissionId !== 'string') return;
    const receipt = {
      apiUrl: entry.apiUrl,
      instanceId: entry.instanceId,
      instanceName: entry.instanceName,
      startedAt: entry.startedAt,
      submissionId: entry.submissionId,
      ambiguous: entry.ambiguous === true,
      operationId: typeof entry.operationId === 'string' ? entry.operationId : undefined,
      reconciliationRequired: entry.reconciliationRequired === true,
    };
    if (receiptKey(receipt) === key) return receipt;
  } catch {
    return;
  }
}

function readReceipt(key: string): PendingDeletion | undefined {
  try {
    return decodeReceipt(key, localStorage.getItem(key));
  } catch {
    return;
  }
}

function readStoredDeletions(): PendingDeletion[] {
  try {
    const receipts: PendingDeletion[] = [];
    for (const key of Object.keys(localStorage)) {
      if (!key.startsWith(receiptPrefix)) continue;
      const receipt = readReceipt(key);
      if (receipt) receipts.push(receipt);
    }
    return receipts;
  } catch {
    return [];
  }
}

export function pendingDeletionsOnServer(records: PendingDeletion[], apiUrl: string): PendingDeletion[] {
  const byInstance = new Map<string, PendingDeletion>();
  for (const record of records) {
    if (record.apiUrl !== apiUrl || matchingCompletion(record) || isDismissed(record)) continue;
    const current = byInstance.get(record.instanceId);
    if (!current || (record.operationId && !current.operationId) ||
        (!!record.operationId === !!current.operationId && record.startedAt >= current.startedAt)) {
      byInstance.set(record.instanceId, record);
    }
  }
  return [...byInstance.values()];
}

const useInstanceDeletionStore = create<InstanceDeletionStore>()((set, get) => {
  function forget(matches: (item: PendingDeletion) => boolean) {
    let removedDismissal = false;
    try {
      for (const item of readStoredDeletions()) {
        if (matches(item)) {
          localStorage.removeItem(receiptKey(item));
          if (dismissedInThisTab.delete(receiptKey(item))) removedDismissal = true;
        }
      }
    } catch {
      // The matching in-memory record can still be removed.
    }
    if (removedDismissal) rememberDeletionDismissals();
    set(({ pending }) => ({ pending: pending.filter((item) => !matches(item)) }));
  }

  function forgetCompleted(receipt: PendingDeletion, completedAt: number) {
    forget((item) => receiptAddress(item) === receiptAddress(receipt) && item.startedAt <= completedAt &&
      (!item.operationId || item.operationId === receipt.operationId));
  }

  function removeCompleted(receipt: PendingDeletion) {
    const completedAt = Date.now();
    try {
      if (receipt.operationId) localStorage.setItem(completionKey(receipt), String(completedAt));
    } catch {
      // Clearing the receipt can succeed even if the quota prevents writing a marker.
    }
    forgetCompleted(receipt, completedAt);
  }

  function remember(receipt: PendingDeletion, requireStorage = false): boolean {
    const before = matchingCompletion(receipt);
    if (before) {
      forgetCompleted(receipt, before);
      return false;
    }
    const key = receiptKey(receipt);
    try {
      // Reserve room while saving the attempt, so recording a later server
      // operation does not require extra quota in the shared storage.
      const record = receipt.operationId ? receipt : { ...receipt, reserved: ' '.repeat(80) };
      localStorage.setItem(key, JSON.stringify(record));
    } catch {
      if (requireStorage) throw new Error('Não foi possível salvar o acompanhamento da exclusão neste navegador.');
      // The saved attempt can still recover the receipt if the update cannot be stored.
    }
    // A second tab may confirm this operation while its pending response is in flight.
    const after = matchingCompletion(receipt);
    if (after) {
      forgetCompleted(receipt, after);
      return false;
    }
    set(({ pending }) => ({ pending: [...pending.filter((item) => receiptKey(item) !== key), receipt] }));
    return true;
  }

  async function submit(attempt: PendingDeletion, auth: LoginCredentials): Promise<DeletionStatus> {
    let result: Awaited<ReturnType<typeof deleteInstance>>;
    try {
      result = await deleteInstance(attempt.instanceId, auth);
    } catch (error) {
      const responseError = error as { status?: number; response?: { status?: number } } | null;
      const status = responseError?.status ?? responseError?.response?.status;
      const definitive = typeof status === 'number' && status >= 400 && status < 500 && ![408, 409, 425, 429].includes(status);
      if (definitive) {
        if (!attempt.ambiguous) forget((item) => receiptKey(item) === receiptKey(attempt) && !item.operationId && !item.ambiguous);
      } else if (!attempt.ambiguous) {
        // Resume an uncertain submission in the same storage slot, even when the browser is full.
        const current = currentReceipt(attempt.apiUrl, attempt.instanceId);
        const stored = readReceipt(receiptKey(attempt));
        if (current && !current.operationId && stored && !stored.operationId) {
          remember({ ...attempt, ambiguous: true });
        }
      }
      throw error;
    }
    if (result.status === 'completed') {
      removeCompleted({ ...attempt, operationId: result.operationId ?? attempt.operationId });
      return 'completed';
    }
    return remember({ ...attempt, operationId: result.operationId, reconciliationRequired: result.status === 'reconciliation' })
      ? result.status
      : 'completed';
  }

  function currentReceipt(apiUrl: string, instanceId: string) {
    return pendingDeletionsOnServer([...get().pending, ...readStoredDeletions()], apiUrl)
      .find((item) => item.instanceId === instanceId);
  }

  return {
    pending: readStoredDeletions().filter((item) => !matchingCompletion(item)),
    dismissUnconfirmedDeletion: (receipt) => {
      if (receipt.apiUrl !== useAuthStore.getState().apiUrl || receipt.operationId) return;
      // Hide the attempt separately from its record. The other tab may be
      // replacing that record with a server receipt at the same time.
      const markers = new Set([...get().pending, ...readStoredDeletions()]
        .filter((item) => receiptAddress(item) === receiptAddress(receipt) &&
          !item.operationId && item.startedAt <= receipt.startedAt)
        .map(receiptKey));
      for (const key of markers) dismissedInThisTab.add(key);
      rememberDeletionDismissals();
      set(({ pending }) => ({ pending: pending.filter((item) => !isDismissed(item)) }));
    },
    requestDeletion: async (instance) => {
      const auth = useAuthStore.getState();
      const fresh = { apiUrl: auth.apiUrl, instanceId: instance.id, instanceName: instance.instanceName, ...newSubmission() };
      const existing = currentReceipt(auth.apiUrl, instance.id);
      if (existing?.operationId) {
        return existing.reconciliationRequired ? 'reconciliation' : 'pending';
      }
      if (existing?.ambiguous) return submit(existing, auth);
      remember(fresh, true);
      return submit(fresh, auth);
    },
    checkDeletion: async (selected) => {
      const auth = useAuthStore.getState();
      if (selected.apiUrl !== auth.apiUrl) throw new Error('O recibo pertence a outro servidor.');
      const receipt = currentReceipt(auth.apiUrl, selected.instanceId) ?? selected;
      if (!receipt.operationId) {
        if (receipt.ambiguous) return submit(receipt, auth);
        const retry = { ...receipt, ...newSubmission() };
        remember(retry, true);
        return submit(retry, auth);
      }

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
      useInstanceDeletionStore.setState({ pending: readStoredDeletions().filter((item) => !matchingCompletion(item)) });
      return;
    }
    if (key.startsWith(completionPrefix) && event.newValue !== null) {
      const completedAt = Number(event.newValue);
      useInstanceDeletionStore.setState(({ pending }) => ({
        pending: pending.filter((item) => item.startedAt > completedAt || (item.operationId
          ? completionKey(item) !== key
          : !key.startsWith(`${completionPrefix}${receiptAddress(item)}:`))),
      }));
      return;
    }
    if (!key.startsWith(receiptPrefix)) return;
    const receipt = readReceipt(key);
    useInstanceDeletionStore.setState(({ pending }) => {
      const inMemory = pending.find((item) => receiptKey(item) === key);
      const previous = decodeReceipt(key, event.oldValue);
      if (!receipt && inMemory?.operationId && previous?.operationId !== inMemory.operationId &&
          !matchingCompletion(inMemory)) {
        return { pending };
      }
      const remaining = pending.filter((item) => receiptKey(item) !== key);
      return { pending: receipt && !matchingCompletion(receipt) ? [...remaining, receipt] : remaining };
    });
  });
}

export default useInstanceDeletionStore;
