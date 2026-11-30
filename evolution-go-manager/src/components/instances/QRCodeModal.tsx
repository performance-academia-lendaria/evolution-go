/**
 * QRCode Modal Component
 * Displays QR code for WhatsApp connection
 */

import { useEffect, useState } from 'react';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
  Button,
} from '@evoapi/design-system';
import { QrCode, RefreshCw, X, CheckCircle2, ShieldCheck, ExternalLink } from 'lucide-react';
import { toast } from 'sonner';
import type { Instance } from '@/types/instance';

interface QRCodeModalProps {
  instance: Instance | null;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onRefresh?: (manual?: boolean) => Promise<boolean>;
}

function passkeyLink(openUrl: string | undefined): string | undefined {
  if (!openUrl) return;
  try {
    const url = new URL(openUrl);
    if (url.origin !== 'https://web.whatsapp.com' || !url.hash.startsWith('#wapk=')) return;
    const encoded = url.hash.slice('#wapk='.length).replace(/-/g, '+').replace(/_/g, '/');
    const ceremony = JSON.parse(atob(encoded)) as { b?: string };
    if (!ceremony.b || ceremony.b === '<SET_PASSKEY_PUBLIC_URL>') return;
    return url.href;
  } catch {
    return undefined;
  }
}

export default function QRCodeModal({
  instance,
  open,
  onOpenChange,
  onRefresh,
}: QRCodeModalProps) {
  const [isRefreshing, setIsRefreshing] = useState(false);
  const [expiredPasskeyAt, setExpiredPasskeyAt] = useState<number>();
  const passkeyExpiresAt = instance?.qrcode?.passkeyExpiresAt;
  const passkeyExpired = passkeyExpiresAt !== undefined &&
    (expiredPasskeyAt === passkeyExpiresAt || Date.now() >= passkeyExpiresAt);

  useEffect(() => {
    if (!open || instance?.connected || passkeyExpiresAt === undefined) return;
    const timer = window.setTimeout(() => setExpiredPasskeyAt(passkeyExpiresAt), Math.max(0, passkeyExpiresAt - Date.now()));
    return () => window.clearTimeout(timer);
  }, [open, instance?.connected, passkeyExpiresAt]);

  // Auto-refresh every 10 seconds to check connection status and update QR code
  useEffect(() => {
    if (!open || !instance || instance.connected) return;

    const interval = setInterval(() => {
      if (onRefresh) {
        console.log('Auto-refreshing QR Code and checking connection...');
        onRefresh().catch((err) => {
          console.error('Auto-refresh failed:', err);
        });
      }
    }, 10000); // 10 seconds (faster polling to detect connection)

    return () => clearInterval(interval);
  }, [open, instance, onRefresh]);

  const handleRefresh = async () => {
    if (!onRefresh) return;

    setIsRefreshing(true);
    try {
      if (await onRefresh(true)) toast.success('QR Code atualizado!');
    } catch (error) {
      console.error('Erro ao atualizar QR Code:', error);
      toast.error('Erro ao atualizar QR Code');
    } finally {
      setIsRefreshing(false);
    }
  };

  if (!instance) return null;

  // If already connected, show success message
  if (instance.connected) {
    return (
      <Dialog open={open} onOpenChange={onOpenChange}>
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2 text-green-500">
              <CheckCircle2 className="h-5 w-5" />
              Conectado com Sucesso!
            </DialogTitle>
            <DialogDescription className="text-sidebar-foreground/70">
              A instância {instance.instanceName} foi conectada ao WhatsApp.
            </DialogDescription>
          </DialogHeader>

          <div className="flex flex-col items-center gap-4 py-6">
            <div className="rounded-full bg-green-500/10 p-4">
              <CheckCircle2 className="h-12 w-12 text-green-500" />
            </div>
            {instance.profileName && (
              <div className="text-center">
                <p className="text-sm text-sidebar-foreground/60">
                  Conectado como
                </p>
                <p className="text-lg font-semibold text-sidebar-foreground">
                  {instance.profileName}
                </p>
              </div>
            )}
          </div>

          <div className="flex justify-end">
            <Button
              onClick={() => onOpenChange(false)}
              className="w-full sm:w-auto"
            >
              Fechar
            </Button>
          </div>
        </DialogContent>
      </Dialog>
    );
  }

  if (instance.qrcode?.passkeyStage && !passkeyExpired) {
    const openUrl = passkeyLink(instance.qrcode.passkeyOpenUrl);
    const passkeyCode = instance.qrcode.passkeyCode;
    return (
      <Dialog open={open} onOpenChange={onOpenChange}>
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2">
              <ShieldCheck className="h-5 w-5 text-primary" />
              Chave de acesso (passkey)
            </DialogTitle>
            <DialogDescription className="text-sidebar-foreground/70">
              A conta exige uma chave de acesso para concluir a conexão da instância{' '}
              <strong>{instance.instanceName}</strong>.
            </DialogDescription>
          </DialogHeader>

          {passkeyCode && (
            <div className="rounded-lg bg-sidebar-accent p-3 text-center">
              <p className="text-xs text-sidebar-foreground/60">Código de confirmação</p>
              <p className="mt-1 font-mono text-lg font-semibold tracking-widest">{passkeyCode}</p>
              <p className="mt-1 text-xs text-sidebar-foreground/60">
                Confirme na aba do WhatsApp Web se o código coincide.
              </p>
            </div>
          )}

          <ol className="list-decimal space-y-1 pl-5 text-sm text-sidebar-foreground/70">
            <li>Instale a extensão Evolution Passkey Helper no Chrome ou Edge.</li>
            <li>Abra o WhatsApp Web pelo botão abaixo.</li>
            <li>Toque em Autenticar com chave de acesso e confirme com biometria ou PIN.</li>
            <li>Volte para esta tela e aguarde a conexão.</li>
          </ol>

          {!openUrl && (
            <p className="rounded-lg border border-amber-500/40 bg-amber-500/10 p-3 text-xs text-amber-500">
              Confira a configuração de PASSKEY_PUBLIC_URL no servidor para abrir o WhatsApp Web.
            </p>
          )}

          <div className="flex justify-end gap-2">
            <Button
              disabled={!openUrl}
              onClick={() => {
                if (passkeyExpiresAt !== undefined && Date.now() >= passkeyExpiresAt) {
                  setExpiredPasskeyAt(passkeyExpiresAt);
                  return;
                }
                if (openUrl) window.open(openUrl, '_blank', 'noopener,noreferrer');
              }}
            >
              <ExternalLink className="mr-2 h-4 w-4" />
              Abrir WhatsApp Web
            </Button>
            <Button variant="outline" onClick={() => onOpenChange(false)}>Fechar</Button>
          </div>

          <a
            className="text-center text-xs text-primary underline"
            href="https://github.com/evolution-foundation/evolution-go/tree/main/passkey-helper"
            target="_blank"
            rel="noopener noreferrer"
          >
            Baixar Evolution Passkey Helper
          </a>
        </DialogContent>
      </Dialog>
    );
  }

  // Show QR Code
  const pairingStatus = instance.qrcode?.passkeyRefreshFailed ? 'Não foi possível atualizar a chave de acesso.' :
    passkeyExpired ? 'A chave de acesso expirou. Atualize para tentar novamente.' : undefined;
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <QrCode className="h-5 w-5 text-primary" />
            Conectar WhatsApp
          </DialogTitle>
          <DialogDescription className="text-sidebar-foreground/70">
            {pairingStatus ? 'Atualize para continuar a conexão da instância ' :
              'Escaneie o QR Code abaixo com seu WhatsApp para conectar a instância '}
            <strong>{instance.instanceName}</strong>
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4">
          {/* QR Code Display */}
          <div className="flex flex-col items-center gap-4">
            {instance.qrcode?.base64 ? (
              <div className="rounded-lg border-2 border-sidebar-border bg-white p-4">
                <img
                  src={instance.qrcode.base64}
                  alt="QR Code"
                  className="h-64 w-64"
                />
              </div>
            ) : (
              <div className="flex h-64 w-64 items-center justify-center rounded-lg border-2 border-dashed border-sidebar-border bg-sidebar">
                <div className="text-center">
                  <QrCode className="mx-auto h-12 w-12 text-sidebar-foreground/40" />
                  <p className="mt-2 text-sm text-sidebar-foreground/60">
                    {pairingStatus ?? 'Aguardando QR Code...'}
                  </p>
                </div>
              </div>
            )}

            {/* Pairing Code (if available) */}
            {instance.qrcode?.pairingCode && (
              <div className="w-full rounded-lg bg-sidebar-accent p-3 text-center">
                <p className="text-xs text-sidebar-foreground/60">
                  Código de Pareamento
                </p>
                <p className="mt-1 font-mono text-lg font-semibold text-sidebar-foreground">
                  {instance.qrcode.pairingCode}
                </p>
              </div>
            )}
          </div>

          {/* Instructions */}
          <div className="rounded-lg bg-sidebar-accent p-4">
            <p className="text-sm font-medium text-sidebar-foreground">
              Como conectar:
            </p>
            <ol className="mt-2 space-y-1 text-sm text-sidebar-foreground/70">
              <li>1. Abra o WhatsApp no seu celular</li>
              <li>2. Toque em Menu ou Configurações</li>
              <li>3. Toque em Dispositivos conectados</li>
              <li>4. Toque em Conectar um dispositivo</li>
              <li>5. Aponte seu celular para esta tela para capturar o código</li>
            </ol>
          </div>

          {/* Actions */}
          <div className="flex gap-2">
            <Button
              variant="outline"
              onClick={handleRefresh}
              disabled={isRefreshing}
              className="flex-1 bg-sidebar border-sidebar-border text-sidebar-foreground hover:bg-sidebar-accent"
            >
              {isRefreshing ? (
                <>
                  <RefreshCw className="mr-2 h-4 w-4 animate-spin" />
                  Atualizando...
                </>
              ) : (
                <>
                  <RefreshCw className="mr-2 h-4 w-4" />
                  Atualizar QR Code
                </>
              )}
            </Button>
            <Button
              variant="outline"
              onClick={() => onOpenChange(false)}
              className="bg-sidebar border-sidebar-border text-sidebar-foreground hover:bg-sidebar-accent"
            >
              <X className="h-4 w-4" />
            </Button>
          </div>
        </div>
      </DialogContent>
    </Dialog>
  );
}
