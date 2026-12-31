import {Namespace, Socket} from 'socket.io';
import {ISocket} from '../interfaces/ws';
import {CheckUserArticlePermission} from '../services/user';
import {DisconnectSocket} from '../services/wsClient';
import {GetArticleRoomName} from '../services/wsRoom';

export default async function (
  _namespace: Namespace,
  socket: Socket,
  data: {articleId: string},
) {
  const {uid} = (socket as unknown as ISocket).state;
  const articleId =
    typeof data?.articleId === 'string' ? data.articleId.trim() : '';
  if (!uid || !articleId) {
    return DisconnectSocket(socket);
  }
  const {hasPermission} = await CheckUserArticlePermission(uid, articleId);
  if (!hasPermission) {
    return DisconnectSocket(socket);
  }
  const roomName = GetArticleRoomName(articleId);
  await socket.join(roomName);
}
