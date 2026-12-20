{-# LANGUAGE CPP #-}

module Erebos.Network (
    Server,
    startServer,
    stopServer,
    getCurrentPeerList,
    getNextPeerChange,
    getNextPeerChangeChan,
    getServerAddresses,
    ServerOptions(..), serverIdentity, defaultServerOptions,
    ServicePacketTracer, servicePacketTracer,

    Peer, peerServer, peerStorage,
    PeerAddress(..), getPeerAddress, getPeerAddresses,
    PeerIdentity(..), getPeerIdentity,
    WaitingRef, wrDigest,
    Service(..),

    PeerAddressType(..),
    receivedFromCustomAddress,

    serverPeer,
    serverPeerCustom,
    serverPeerMultiaddr,
    findPeer,
    dropPeer, dropPeerAddress,
    isPeerDropped,
    sendToPeer, sendManyToPeer,
    sendToPeerStored, sendManyToPeerStored,
    sendToPeerWith,
    runPeerService,
    modifyServiceGlobalState,
    requestDataFromPeer, DataRequestResult(..),

    discoveryPort,
) where

import Control.Concurrent
import Control.Concurrent.STM
import Control.Exception
import Control.Monad
import Control.Monad.Except
import Control.Monad.Reader
import Control.Monad.State

import Data.ByteString (ByteString)
import Data.ByteString.Char8 qualified as BC
import Data.ByteString.Lazy qualified as BL
import Data.Function
import Data.List
import Data.Map (Map)
import Data.Map qualified as M
import Data.Maybe
import Data.Typeable
import Data.Word

import Foreign.C.Types
import Foreign.Marshal.Alloc
import Foreign.Marshal.Array
import Foreign.Ptr
import Foreign.Storable as F

import GHC.Conc.Sync (unsafeIOToSTM)

#ifdef ENABLE_SOCKETS
import Network.Socket hiding (ControlMessage)
import Network.Socket.ByteString qualified as S
#endif

import System.IO.Error

import Erebos.Error
import Erebos.Identity
import Erebos.Network.Address
import Erebos.Network.Channel
import Erebos.Network.Protocol
import Erebos.Object.Internal
import Erebos.PubKey
import Erebos.Service
import Erebos.State
import Erebos.Storable.Internal
import Erebos.Storage
import Erebos.Storage.Head
import Erebos.Storage.Key
import Erebos.Storage.Merge
import Erebos.Util

import Service


discoveryPort :: PortNumber
discoveryPort = 29665

#ifdef ENABLE_SOCKETS
discoveryMulticastGroup :: HostAddress6
discoveryMulticastGroup = tupleToHostAddress6 (0xff12, 0xb6a4, 0x6b1f, 0x0969, 0xcaee, 0xacc2, 0x5c93, 0x73e1) -- ff12:b6a4:6b1f:969:caee:acc2:5c93:73e1
#endif

announceIntervalSeconds :: Int
announceIntervalSeconds = 60


data Server = Server
    { serverStorage :: Storage
    , serverTempStorage :: Storage
    , serverOptions :: ServerOptions
    , serverOrigHead :: Head LocalState
    , serverCurrentHead :: MVar (Head LocalState)
    , serverIdentity_ :: MVar UnifiedIdentity
    , serverThreads :: MVar [ ThreadId ]
#ifdef ENABLE_SOCKETS
    , serverSocket :: MVar Socket
    , serverSocketClosed :: MVar ()
#endif
    , serverRawPath :: SymFlow ( PeerAddress, BC.ByteString )
    , serverControlFlow :: Flow (ControlMessage PeerAddress) (ControlRequest PeerAddress)
    , serverDataResponse :: TQueue ( Peer, Connection PeerAddress, ReceivedDataResponse )
    , serverIOActions :: TQueue (ExceptT ErebosError IO ())
    , serverServices :: [ SomeService ]
    , serverServiceStates :: TMVar (Map ServiceID SomeServiceGlobalState)
    , serverPeers :: TVar [ Peer ]
    , serverChanPeer :: TChan Peer
    , serverErrorLog :: TQueue String
    }

serverIdentity :: Server -> IO UnifiedIdentity
serverIdentity = readMVar . serverIdentity_

getCurrentPeerList :: Server -> IO [ Peer ]
getCurrentPeerList = atomically . readTVar . serverPeers

getNextPeerChange :: Server -> IO Peer
getNextPeerChange = atomically . readTChan . serverChanPeer

getNextPeerChangeChan :: Server -> IO (TChan Peer)
getNextPeerChangeChan = atomically . dupTChan . serverChanPeer

data ServerOptions = ServerOptions
    { serverPort :: PortNumber
    , serverRetryUnspecifiedPort :: Bool
    , serverLocalDiscovery :: Bool
    , serverErrorPrefix :: String
    , serverTestLog :: Bool
    , serverServicePacketTracers :: [ ServicePacketTracer ]
    }

defaultServerOptions :: ServerOptions
defaultServerOptions = ServerOptions
    { serverPort = discoveryPort
    , serverRetryUnspecifiedPort = True
    , serverLocalDiscovery = True
    , serverErrorPrefix = ""
    , serverTestLog = False
    , serverServicePacketTracers = []
    }

data ServicePacketTracer = forall s. Service s => ServicePacketTracer (Peer -> PeerAddress -> Stored s -> IO ())

servicePacketTracer :: forall s. Service s => (Peer -> PeerAddress -> Stored s -> IO ()) -> ServicePacketTracer
servicePacketTracer = ServicePacketTracer


data Peer = Peer
    { peerServer_ :: Server
    , peerData :: TVar PeerData
    }

data PeerData = PeerData
    { peerState :: TVar PeerState
    , peerIdentityVar :: TVar PeerIdentity
    , peerServiceState :: TMVar (M.Map ServiceID SomeServiceState)
    , peerWaitingRefs :: TMVar [ WaitingRef ]
    }

readPeerVar :: (PeerData -> TVar a) -> Peer -> STM a
readPeerVar sel = readTVar . sel <=< readTVar . peerData

writePeerVar :: (PeerData -> TVar a) -> Peer -> a -> STM ()
writePeerVar sel peer x = do
    dvar <- readTVar (peerData peer)
    writeTVar (sel dvar) x

takePeerVar :: (PeerData -> TMVar a) -> Peer -> STM a
takePeerVar sel = takeTMVar . sel <=< readTVar . peerData

putPeerVar :: (PeerData -> TMVar a) -> Peer -> a -> STM ()
putPeerVar sel peer x = do
    dvar <- readTVar (peerData peer)
    putTMVar (sel dvar) x

mergePeerWith :: Peer -> Peer -> STM ()
mergePeerWith target source = do
    sstates <- takePeerVar peerServiceState source
    wrefs <- takePeerVar peerWaitingRefs source

    pdata <- readTVar (peerData target)
    targetState <- readTVar (peerState pdata)
    sourceState <- readPeerVar peerState source
    writeTVar (peerState pdata) =<< case ( targetState, sourceState ) of
        ( PeerInit a as packets, PeerInit a' as' packets' ) -> do
            return $ PeerInit a (as ++ a' : as') (packets ++ packets')
        ( PeerInit a as packets, PeerConnecting c' cs' as' packets' ) -> do
            let ( es, ps ) = partitionSecure packets
            writeFlowBulk (connData c') $ reverse ps
            return $ PeerConnecting c' cs' (a : as ++ as') (es ++ packets')
        ( PeerInit a as packets, PeerConnected c' cs' as' ) -> do
            writeFlowBulk (connData c') $ reverse packets
            return $ PeerConnected c' cs' (a : as ++ as')

        ( PeerConnecting c cs as packets, PeerInit a' as' packets' ) -> do
            let ( es', ps' ) = partitionSecure packets'
            writeFlowBulk (connData c) $ reverse ps'
            return $ PeerConnecting c cs (as ++ a' : as') (packets ++ es')
        ( PeerConnecting c cs as packets, PeerConnecting c' cs' as' packets' ) -> do
            return $ PeerConnecting c (cs ++ c' : cs') (as ++ as') (packets ++ packets')
        ( PeerConnecting c cs as packets, PeerConnected c' cs' as' ) -> do
            writeFlowBulk (connData c') $ reverse $ map toSecurityRequirement packets
            return $ PeerConnected c' (c : cs ++ cs') (as ++ as')

        ( PeerConnected c cs as, PeerInit a' as' packets' ) -> do
            writeFlowBulk (connData c) $ reverse packets'
            return $ PeerConnected c cs (as ++ a' : as')
        ( PeerConnected c cs as, PeerConnecting c' cs' as' packets' ) -> do
            writeFlowBulk (connData c) $ reverse $ map toSecurityRequirement packets'
            return $ PeerConnected c (cs ++ c' : cs') (as ++ as')
        ( PeerConnected c cs as, PeerConnected c' cs' as' ) -> do
            return $ PeerConnected c (cs ++ c' : cs') (as ++ as')

        ( cur, PeerDropped _ ) -> do
            return cur
        ( cur@(PeerDropped _), _) -> do
            return cur

    putTMVar (peerServiceState pdata) . (`M.union` sstates) =<<
        takeTMVar (peerServiceState pdata)
    putTMVar (peerWaitingRefs pdata) . (++ wrefs) =<<
        takeTMVar (peerWaitingRefs pdata)
    writeTVar (peerData source) pdata

    modifyTVar' (serverPeers (peerServer source)) $ filter (/= source)


-- | Get current main address of the peer (used to send new packets).
getPeerAddress :: MonadIO m => Peer -> m PeerAddress
getPeerAddress peer = liftIO $ atomically $ do
    readPeerVar peerState peer >>= return . \case
        PeerInit a _ _ -> a
        PeerConnecting c _ _ _ -> connAddress c
        PeerConnected c _ _ -> connAddress c
        PeerDropped a -> a

-- | Get all known addresses of given peer.
getPeerAddresses :: MonadIO m => Peer -> m [ PeerAddress ]
getPeerAddresses = liftIO . atomically . getPeerAddressesSTM

getPeerAddressesSTM :: Peer -> STM [ PeerAddress ]
getPeerAddressesSTM peer = do
    readPeerVar peerState peer >>= return . \case
        PeerInit a _ _ -> [ a ]
        PeerConnecting c cs _ _ -> connAddress c : map connAddress cs
        PeerConnected c cs _ -> connAddress c : map connAddress cs
        PeerDropped a -> [ a ]

peerHasAddress :: PeerAddress -> Peer -> STM Bool
peerHasAddress paddr peer = (paddr `elem`) <$> getPeerAddressesSTM peer

peerServer :: Peer -> Server
peerServer = peerServer_

peerStorage :: Peer -> Storage
peerStorage = serverTempStorage . peerServer

getPeerChannel :: Peer -> STM ChannelState
getPeerChannel peer =
    readPeerVar peerState peer >>= \case
        PeerInit {} -> return ChannelNone
        PeerConnecting conn _ _ _ -> connGetChannel conn
        PeerConnected conn _ _ -> connGetChannel conn
        PeerDropped {} -> return ChannelClosed

instance Eq Peer where
    (==) = (==) `on` peerData

class (Eq addr, Ord addr, Show addr, Typeable addr) => PeerAddressType addr where
    sendBytesToAddress :: addr -> ByteString -> IO ()
    connectionToAddressClosed :: addr -> IO ()
    isReliableTransport :: proxy addr -> Bool
    isReliableTransport _ = False

data PeerAddress
    = forall addr. PeerAddressType addr => CustomPeerAddress addr
    | DatagramAddress SockAddr

instance Show PeerAddress where
    show (CustomPeerAddress addr) = show addr

    show (DatagramAddress saddr) =
        case inetFromSockAddr saddr of
            Just ( addr, port ) -> unwords [ show addr, show port ]
            _ -> show saddr

instance Eq PeerAddress where
    CustomPeerAddress addr == CustomPeerAddress addr'
        | Just addr'' <- cast addr' = addr == addr''
    DatagramAddress addr == DatagramAddress addr' = mapSockAddrToIPv6 addr == mapSockAddrToIPv6 addr'
    _                    == _                     = False

instance Ord PeerAddress where
    compare (CustomPeerAddress addr) (CustomPeerAddress addr')
        | Just addr'' <- cast addr' = compare addr addr''
        | otherwise = compare (typeOf addr) (typeOf addr')
    compare (CustomPeerAddress _   ) _                         = LT
    compare _                        (CustomPeerAddress _    ) = GT

    compare (DatagramAddress addr) (DatagramAddress addr') =
        compare (mapSockAddrToIPv6 addr) (mapSockAddrToIPv6 addr')

instance ProtocolAddressType PeerAddress where
    addrIsReliableTransport = \case
        CustomPeerAddress (_ :: a) -> isReliableTransport (Proxy @a)
        DatagramAddress _ -> False


data PeerIdentity
    = PeerIdentityUnknown (TVar [ UnifiedIdentity -> ExceptT ErebosError IO () ])
    | PeerIdentityRef WaitingRef (TVar [ UnifiedIdentity -> ExceptT ErebosError IO () ])
    | PeerIdentityFull UnifiedIdentity

-- | Get currently known identity of the given peer
getPeerIdentity :: MonadIO m => Peer -> m PeerIdentity
getPeerIdentity = liftIO . atomically . readPeerVar peerIdentityVar


data PeerState
    = PeerInit PeerAddress [ PeerAddress ] [ QueuedPacket SecurityRequirement ]
    | PeerConnecting (Connection PeerAddress) [ Connection PeerAddress ] [ PeerAddress ] [ QueuedPacket EncryptedOnly' ]
    | PeerConnected (Connection PeerAddress) [ Connection PeerAddress ] [ PeerAddress ]
    | PeerDropped PeerAddress

type QueuedPacket a = ( a, TransportPacket Ref, [ TransportHeaderItem ] )

data EncryptedOnly' = EncryptedOnly'

partitionSecure :: [ QueuedPacket SecurityRequirement ] -> ( [ QueuedPacket EncryptedOnly' ], [ QueuedPacket SecurityRequirement ] )
partitionSecure (( secure, packet, ackedBy ) : xs)
    | secure >= EncryptedOnly = ( ( EncryptedOnly', packet, ackedBy ) : es, ps )
    | otherwise               = ( es, ( secure, packet, ackedBy ) : ps )
  where
    ( es, ps ) = partitionSecure xs
partitionSecure [] = ( [], [] )

toSecurityRequirement :: QueuedPacket EncryptedOnly' -> QueuedPacket SecurityRequirement
toSecurityRequirement ( EncryptedOnly', packet, ackedBy ) = ( EncryptedOnly, packet, ackedBy )


lookupServiceType :: [TransportHeaderItem] -> Maybe ServiceID
lookupServiceType (ServiceType stype : _) = Just stype
lookupServiceType (_ : hs) = lookupServiceType hs
lookupServiceType [] = Nothing

lookupNewStreams :: [TransportHeaderItem] -> [Word8]
lookupNewStreams (StreamOpen num : rest) = num : lookupNewStreams rest
lookupNewStreams (_ : rest) = lookupNewStreams rest
lookupNewStreams [] = []


data ReceivedDataResponse
    = AddedWaitingRef [ PartialRef ]
    | ReceivedDataResponse PartialRef
    | ReceivedRejected RefDigest

newWaitingRef :: Storage -> RefDigest -> (Ref -> WaitingRefCallback) -> PacketHandler WaitingRef
newWaitingRef st dgst act = do
    peer <- gets phPeer
    conn <- gets phConnection
    prefs <- gets phRequestRefs
    liftSTM $ newWaitingRefSTM st peer conn prefs dgst maxBound $ \case
        DataRequestFulfilled ref -> act ref
        _                        -> return ()

newWaitingRefSTM :: Storage -> Peer -> Connection PeerAddress -> [ PartialRef ] -> RefDigest -> Word64 -> (DataRequestResult -> WaitingRefCallback) -> STM WaitingRef
newWaitingRefSTM st peer conn prefs dgst bound cb = do
    pst <- unsafeIOToSTM $ derivePartialStorage st
    wref <- WaitingRef st pst dgst bound cb <$> newTVar (Left [])
    putPeerVar peerWaitingRefs peer . (wref :) =<< takePeerVar peerWaitingRefs peer
    writeTQueue (serverDataResponse $ peerServer peer) ( peer, conn, AddedWaitingRef prefs )
    return wref

completeDataRequest :: Server -> WaitingRef -> DataRequestResult -> IO ()
completeDataRequest server WaitingRef {..} result = do
    join $ atomically $ do
        readTVar wrefStatus >>= \case
            Left _ -> do
                writeTVar wrefStatus $ Right result
                return $ forkServerThread server "request-fulfilled" $ runExceptT (wrefAction result) >>= \case
                    Left err -> atomically $ writeTQueue (serverErrorLog server) (showErebosError err)
                    Right () -> return ()
            Right _ -> do
                -- callback already called
                return $ return ()


forkServerThread :: Server -> String -> IO () -> IO ()
forkServerThread server label act = do
    modifyMVar_ (serverThreads server) $ \ts -> do
        t <- forkIO $ do
            t <- myThreadId
            catchAndLogError act
            modifyMVar_ (serverThreads server) $ return . filter (/=t)
        return (t:ts)
  where
    catchAndLogError = handle $ \(e :: SomeException) ->
        atomically $ writeTQueue (serverErrorLog server) $ "server " <> label <> ": " <> show e

forkServerThreadForever :: Server -> String -> IO () -> IO ()
forkServerThreadForever server label act = do
    forkServerThread server label $ forever $ handle handler act
  where
    handler e
        | Just ae <- fromException @SomeAsyncException e
        = throwIO ae
        | otherwise
        = atomically $ writeTQueue (serverErrorLog server) $ "server " <> label <> ": " <> show e


startServer :: ServerOptions -> Head LocalState -> (String -> IO ()) -> [SomeService] -> IO Server
startServer serverOptions serverOrigHead logd' serverServices = do
    let serverStorage = headStorage serverOrigHead
    serverTempStorage <- deriveEphemeralStorage serverStorage
    serverCurrentHead <- newMVar serverOrigHead
    serverIdentity_ <- newMVar $ headLocalIdentity serverOrigHead
    serverThreads <- newMVar []
#ifdef ENABLE_SOCKETS
    serverSocket <- newEmptyMVar
    serverSocketClosed <- newEmptyMVar
#endif
    (serverRawPath, protocolRawPath) <- newFlowIO
    (serverControlFlow, protocolControlFlow) <- newFlowIO
    serverDataResponse <- newTQueueIO
    serverIOActions <- newTQueueIO
    serverServiceStates <- newTMVarIO M.empty
    serverPeers <- newTVarIO []
    serverChanPeer <- newTChanIO
    serverErrorLog <- newTQueueIO
    let server = Server {..}

    chanSvc <- newTQueueIO

    let logd = writeTQueue serverErrorLog
    forkServerThread server "logger" $ forever $ do
        logd' . (serverErrorPrefix serverOptions <>) =<< atomically (readTQueue serverErrorLog)

    logt <- if
        | serverTestLog serverOptions -> do
            serverTestLog <- newTQueueIO
            forkServerThread server "test-logger" $ forever $ do
                logd' =<< atomically (readTQueue serverTestLog)
            return $ writeTQueue serverTestLog
        | otherwise -> do
            return $ \_ -> return ()

    forkServerThreadForever server "data-response-worker" $ dataResponseWorker server
    forkServerThreadForever server "io-action-worker" $ do
        either (atomically . logd . showErebosError) return =<< runExceptT =<<
            atomically (readTQueue serverIOActions)

    let loop sock = do
#ifdef ENABLE_SOCKETS
            when (serverLocalDiscovery serverOptions) $ forkServerThread server "discovery" $ do
                announceAddreses <- fmap concat $ sequence $
                    [ map (SockAddrInet6 discoveryPort 0 discoveryMulticastGroup) <$> joinMulticast sock
                    , getBroadcastAddresses discoveryPort
                    ]
                forever $ do
                    atomically $ writeFlowBulk serverControlFlow $ map (SendAnnounce . DatagramAddress) announceAddreses
                    threadDelay $ announceIntervalSeconds * 1000 * 1000
#endif

            let announceUpdate identity = do
                    st <- derivePartialStorage serverStorage
                    let selfRef = partialRef st $ storedRef $ idExtData identity
                        updateRefs = map refDigest $ selfRef : map (partialRef st . storedRef) (idUpdates identity)
                        ackedBy = concat [[ Acknowledged r, Rejected r, DataRequest r ] | r <- updateRefs ]
                        hitems = map AnnounceUpdate updateRefs
                        packet = TransportPacket (TransportHeader $  hitems) []

                    ps <- atomically $ readTVar serverPeers
                    forM_ ps $ \peer -> atomically $ do
                        ((,) <$> readPeerVar peerIdentityVar peer <*> getPeerChannel peer) >>= \case
                            ( PeerIdentityFull _, ChannelEstablished {} ) ->
                                sendToPeerS peer ackedBy packet
                            _  -> return ()

            void $ watchHead serverOrigHead $ \h -> do
                let idt = headLocalIdentity h
                changedId <- modifyMVar serverIdentity_ $ \cur ->
                    return (idt, cur /= idt)
                when changedId $ do
                    writeFlowIO serverControlFlow $ UpdateSelfIdentity idt
                    announceUpdate idt

            forM_ serverServices $ \(SomeService service _) -> do
                forM_ (serviceStorageWatchers service) $ \case
                    SomeStorageWatcher sel act -> do
                        watchHeadWith serverOrigHead (sel . headStoredObject) $ \_ -> do
                            atomically $ do
                                readTVar serverPeers >>= \ps -> forM_ ps $ \peer -> do
                                    readPeerVar peerIdentityVar peer >>= \case
                                        PeerIdentityFull _ -> writeTQueue serverIOActions $ do
                                            runPeerService peer $ act . sel =<< svcGetLocal
                                        _ -> return ()
                    SomeStorageWatcherHC sel act -> do
                        watchHeadWith serverOrigHead (\h -> sel (headStoredObject h) (headCache h)) $ \_ -> do
                            atomically $ do
                                readTVar serverPeers >>= \ps -> forM_ ps $ \peer -> do
                                    readPeerVar peerIdentityVar peer >>= \case
                                        PeerIdentityFull _ -> writeTQueue serverIOActions $ do
                                            runPeerService peer $ act =<< (sel <$> getLocalHead <*> getLocalHeadCache @LocalState Proxy)
                                        _ -> return ()
                    GlobalStorageWatcher sel act -> do
                        watchHeadWith serverOrigHead (sel . headStoredObject) $ \x -> do
                            atomically $ writeTQueue serverIOActions $ do
                                act server x
                    GlobalStorageWatcherH sel act -> do
                        watchHeadWith serverOrigHead sel $ \x -> do
                            atomically $ writeTQueue serverIOActions $ do
                                act server x

#ifdef ENABLE_SOCKETS
            forkServerThread server "receiver" $ forever $ do
                (msg, saddr) <- S.recvFrom sock 4096
                writeFlowIO serverRawPath (DatagramAddress saddr, msg)
#endif

            forkServerThread server "sender" $ forever $ do
                ( paddr, msg ) <- readFlowIO serverRawPath
                let logAndDropAddress :: SomeException -> IO ()
                    logAndDropAddress e
                        | Just ae <- fromException @SomeAsyncException e = throwIO ae
                        | otherwise = do
                            atomically . logd $ "failed to send packet to " ++ show paddr ++ ": " ++ show e
                            dropPeerAddress server paddr
                handle logAndDropAddress $ do
                    case paddr of
                        CustomPeerAddress addr -> sendBytesToAddress addr msg
                        DatagramAddress addr -> case addr of
#ifdef ENABLE_SOCKETS
                            _ -> void $ S.sendTo sock msg addr
#endif

            forkServerThreadForever server "control-handler" $ do
                readFlowIO serverControlFlow >>= \case
                    NewConnection conn mbpid -> do
                        let paddr = connAddress conn
                        forkServerThread server "peer-handler" $ do
                            mbPeer <- atomically $ do
                                pvalue <- readTVar serverPeers
                                findM (peerHasAddress paddr) pvalue >>= \case
                                    Just peer -> readPeerVar peerState peer >>= \case
                                        PeerInit addr addrs packets -> do
                                            connGetChannel conn >>= \case
                                                ChannelEstablished {} -> do
                                                    writeFlowBulk (connData conn) $ reverse packets
                                                    writePeerVar peerState peer $ PeerConnected conn [] (filter (/= paddr) (addr : addrs))
                                                _ -> do
                                                    let ( es, ps ) = partitionSecure packets
                                                    writeFlowBulk (connData conn) $ reverse ps
                                                    writePeerVar peerState peer $ PeerConnecting conn [] (filter (/= paddr) (addr : addrs)) es
                                            return (Just peer)
                                        _ -> do
                                            connClose [] conn
                                            return Nothing
                                    Nothing -> do
                                        peer <- mkPeer server paddr []
                                        connGetChannel conn >>= \case
                                            ChannelEstablished {} -> writePeerVar peerState peer $ PeerConnected conn [] []
                                            _ -> writePeerVar peerState peer $ PeerConnecting conn [] [] []
                                        writeTVar serverPeers $ peer : pvalue
                                        return (Just peer)

                            forM_ mbPeer $ \peer -> do
                                case mbpid of
                                    Just dgst -> do
                                        self <- readMVar serverIdentity_
                                        atomically $ runPacketHandler False peer conn [] $ do
                                            readPeerVarP peerIdentityVar peer >>= \case
                                                PeerIdentityUnknown idwait -> do
                                                    wref <- newWaitingRef serverTempStorage dgst $ handleIdentityAnnounce self peer
                                                    addHeader $ AnnounceSelf $ refDigest $ storedRef $ idData self
                                                    writePeerVarP peerIdentityVar peer $ PeerIdentityRef wref idwait
                                                    liftSTM $ writeTChan serverChanPeer peer

                                                PeerIdentityRef wref _ -> do
                                                    addHeader $ AnnounceSelf $ refDigest $ storedRef $ idData self
                                                    addHeader $ DataRequest $ wrefDigest wref

                                                PeerIdentityFull pid -> do
                                                    liftSTM $ writeTQueue serverIOActions $ do
                                                        setupChannel self peer conn pid

                                    Nothing -> return ()

                                let peerLoop = readFlowIO (connData conn) >>= \case
                                        Just ( secure, TransportPacket header objs ) -> do
                                            pst <- derivePartialStorage serverStorage
                                            prefs <- forM objs $ storeObject pst
                                            identity <- readMVar serverIdentity_
                                            let svcs = map someServiceID serverServices
                                            handlePacket conn identity secure peer chanSvc svcs header pst prefs
                                            peerLoop
                                        Nothing -> do
                                            case paddr of
                                                DatagramAddress _ -> return ()
                                                CustomPeerAddress caddr -> connectionToAddressClosed caddr `catch`
                                                    \(e :: SomeException) -> atomically $ logd $ "connectionToAddressClosed on " <> show paddr <> " failed: " <> show e
                                            atomically $ dropPeerAddressFrom peer paddr []
                                peerLoop

                    ReceivedAnnounce addr _ -> do
                        void $ serverPeer' server addr []

            erebosNetworkProtocol (headLocalIdentity serverOrigHead) logd logt protocolRawPath protocolControlFlow

#ifdef ENABLE_SOCKETS
    withSocketsDo $ do
        let hints = defaultHints
              { addrFlags = [ AI_PASSIVE ]
              , addrFamily = AF_INET6
              , addrSocketType = Datagram
              }
        addr:_ <- getAddrInfo (Just hints) Nothing (Just $ show $ serverPort serverOptions)
        let open = socket (addrFamily addr) (addrSocketType addr) (addrProtocol addr)
            closeAndNotify sock = close sock >> putMVar serverSocketClosed ()
        bracketOnError open closeAndNotify $ \sock -> do
            withFdSocket sock setCloseOnExecIfNeeded
            setSocketOption sock Broadcast 1
            bind sock (addrAddress addr) `catchIOError` \e -> if
                | isAlreadyInUseError e && serverRetryUnspecifiedPort serverOptions
                , SockAddrInet6 _ f h s <- addrAddress addr
                -> do atomically $ logd $ if serverPort serverOptions == discoveryPort
                        then "Failed to bind default discovery port, will not receive discovery packets on local network."
                        else "Failed to bind port " <> show (serverPort serverOptions) <> ", retrying with ephemeral one."
                      bind sock (SockAddrInet6 0 f h s)
                | otherwise -> ioError e
            putMVar serverSocket sock
            forkServerThread server "main-loop" $ do
                loop sock `finally` closeAndNotify sock
#else
    forkServerThread server "main-loop" $ loop ()
#endif

    forkServerThreadForever server "service-handler" $ do
        ( peer, paddr, svc, ref, streams ) <- atomically $ readTQueue chanSvc
        case find ((svc ==) . someServiceID) serverServices of
            Just service@(SomeService (_ :: Proxy s) attr) -> do
                let packet = wrappedLoad @s ref
                forM_ (serverServicePacketTracers serverOptions) $ \case
                    ServicePacketTracer t | Just (t' :: Peer -> PeerAddress -> Stored s -> IO ()) <- cast t -> t' peer paddr packet
                    _ -> return ()
                runPeerServiceOn (Just ( service, attr )) streams paddr peer (serviceHandler packet)
            _ -> atomically $ logd $ "unhandled service '" ++ show (toUUID svc) ++ "'"

    return server

stopServer :: Server -> IO ()
stopServer server@Server {..} = do
    ( global, peerStates ) <- atomically $ do
        readTVar serverPeers >>= \peers -> (,)
            <$> takeTMVar serverServiceStates
            <*> (forM peers $ \p -> ( p, ) <$> takePeerVar peerServiceState p)

    forM_ global $ \(SomeServiceGlobalState (proxy :: Proxy s) gs) -> do
        ps <- forM peerStates $ \( peer, states ) ->
            return $ ( peer, ) $ case M.lookup (serviceID proxy) states of
                Just (SomeServiceState (_ :: Proxy ps) pstate)
                    | Just (Refl :: s :~: ps) <- eqT
                    -> pstate
                _ -> emptyServiceState proxy
        serviceStopServer proxy server gs ps
    mapM_ killThread =<< takeMVar serverThreads
#ifdef ENABLE_SOCKETS
    takeMVar serverSocketClosed
#endif

dataResponseWorker :: Server -> IO ()
dataResponseWorker server = do
    ( peer, conn, npref ) <- atomically (readTQueue $ serverDataResponse server)
    mask $ \restore -> do
        wait <- atomically $ takePeerVar peerWaitingRefs peer
        let putBack = atomically . putPeerVar peerWaitingRefs peer

        list <- (`onException` putBack wait) $ restore $ do
            forM wait $ \wr@WaitingRef {..} -> do
                let handler e
                        | Just ae <- fromException @SomeAsyncException e
                        = throwIO ae
                        | otherwise
                        = do
                            let spref = case npref of
                                    AddedWaitingRef _ -> "added"
                                    ReceivedDataResponse pref -> "received " <> show (refDigest pref)
                                    ReceivedRejected dgst -> "rejected " <> show dgst
                            atomically $ writeTQueue (serverErrorLog server) $
                                "data response " <> spref <> " for " <> (show $ wrDigest wr) <> ": " <> show e
                            completeDataRequest server wr DataRequestFailed
                            return ( Nothing, [] )

                let tryCopy prefs pfilter = atomically (readTVar wrefStatus) >>= \case
                        Left ds -> case pfilter ds of
                            [] -> copyRef wrefStorage (partialRefFromDigest wrefInStorage wrefDigest) >>= \case
                                Right ref -> do
                                    completeDataRequest server wr $ DataRequestFulfilled ref
                                    return ( Nothing, [] )
                                Left dgst | ( pref : _, prefs' ) <- partition ((dgst ==) . refDigest) prefs -> do
                                    Right _ <- copyRef wrefInStorage pref
                                    tryCopy prefs' pfilter
                                Left dgst -> do
                                    atomically (writeTVar wrefStatus $ Left [ dgst ])
                                    return ( Just wr, [ dgst ] )
                            ds' -> do
                                atomically (writeTVar wrefStatus $ Left ds')
                                return ( Just wr, [] )
                        Right _ -> return ( Nothing, [] )

                handle handler $ do
                    case npref of
                        AddedWaitingRef prefs -> do
                            tryCopy prefs id
                        ReceivedDataResponse pref -> do
                            tryCopy [ pref ] (filter $ (refDigest pref /=))
                        ReceivedRejected dgst -> do
                            atomically (readTVar wrefStatus) >>= \case
                                Left ds
                                    | dgst `elem` ds -> do
                                        completeDataRequest server wr DataRequestRejected
                                        return ( Nothing, [] )
                                    | otherwise -> do
                                        return ( Just wr, [] )
                                Right _ -> do
                                    return ( Nothing, [] )

        putBack $ catMaybes $ map fst list

        let reqs = concat $ map snd list
        when (not $ null reqs) $ do
            let packet = TransportPacket (TransportHeader $ map DataRequest reqs) []
                ackedBy = concat [ [ Rejected r, DataResponse r ] | r <- reqs ]
            atomically $ do
                sendToConnPlain conn ackedBy packet


newtype PacketHandler a = PacketHandler { unPacketHandler :: StateT PacketHandlerState (ExceptT String STM) a }
    deriving (Functor, Applicative, Monad, MonadState PacketHandlerState, MonadError String)

instance MonadFail PacketHandler where
    fail = throwError

runPacketHandler :: Bool -> Peer -> Connection PeerAddress -> [ PartialRef ] -> PacketHandler () -> STM ()
runPacketHandler secure phPeer@Peer {..} phConnection phRequestRefs act = do
    let logd = writeTQueue $ serverErrorLog peerServer_
        initial = PacketHandlerState
            { phHead = []
            , phAckedBy = []
            , phBody = []
            , phBodyStream = Nothing
            , phPlaintextReply = False
            , ..
            }
    runExceptT (flip execStateT initial $ unPacketHandler act) >>= \case
        Left err -> do
            logd $ "Error in handling packet from " ++ show (connAddress phConnection) ++ ": " ++ err
        Right ph -> do
            when (not $ null $ phHead ph) $ do
                body <- case phBodyStream ph of
                    Nothing -> return $ phBody ph
                    Just stream -> do
                        writeTQueue (serverIOActions peerServer_) $ void $ liftIO $ forkIO $ do
                            writeByteStringToStream stream $ BL.concat $ map lazyLoadBytes $ phBody ph
                        return []
                let packet = TransportPacket (TransportHeader $ phHead ph) body
                    secreq = case (secure, phPlaintextReply ph) of
                                  (True, _) -> EncryptedOnly
                                  (False, False) -> PlaintextAllowed
                                  (False, True) -> PlaintextOnly
                sendToConnS' secreq phConnection (phAckedBy ph) packet

liftSTM :: STM a -> PacketHandler a
liftSTM = PacketHandler . lift . lift

readPeerVarP :: (PeerData -> TVar a) -> Peer -> PacketHandler a
readPeerVarP sel = liftSTM . readPeerVar sel

writePeerVarP :: (PeerData -> TVar a) -> Peer -> a -> PacketHandler ()
writePeerVarP sel peer = liftSTM . writePeerVar sel peer

data PacketHandlerState = PacketHandlerState
    { phPeer :: Peer
    , phConnection :: Connection PeerAddress
    , phRequestRefs :: [ PartialRef ]
    , phHead :: [ TransportHeaderItem ]
    , phAckedBy :: [ TransportHeaderItem ]
    , phBody :: [ Ref ]
    , phBodyStream :: Maybe RawStreamWriter
    , phPlaintextReply :: Bool
    }

addHeader :: TransportHeaderItem -> PacketHandler ()
addHeader h = modify $ \ph -> ph { phHead = h `appendDistinct` phHead ph }

addAckedBy :: [TransportHeaderItem] -> PacketHandler ()
addAckedBy hs = modify $ \ph -> ph { phAckedBy = foldr appendDistinct (phAckedBy ph) hs }

addBody :: Ref -> PacketHandler ()
addBody r = modify $ \ph -> ph { phBody = r `appendDistinct` phBody ph }

sendBodyAsStream :: PacketHandler ()
sendBodyAsStream = do
    gets phBodyStream >>= \case
        Nothing -> do
            stream <- openStream
            modify $ \ph -> ph { phBodyStream = Just stream }
        Just _ -> return ()

keepPlaintextReply :: PacketHandler ()
keepPlaintextReply = modify $ \ph -> ph { phPlaintextReply = True }

openStream :: PacketHandler RawStreamWriter
openStream = do
    Peer {..} <- gets phPeer
    conn <- gets phConnection
    (hdr, writer, handler) <- liftEither =<< liftSTM (connAddWriteStream conn)

    liftSTM $ writeTQueue (serverIOActions peerServer_) (liftIO $ forkServerThread peerServer_ "stream-writer" handler)
    addHeader hdr
    return writer

acceptStream :: Word8 -> PacketHandler RawStreamReader
acceptStream streamNumber = do
    conn <- gets phConnection
    liftSTM $ connAddReadStream conn streamNumber

appendDistinct :: Eq a => a -> [a] -> [a]
appendDistinct x (y:ys) | x == y    = y : ys
                        | otherwise = y : appendDistinct x ys
appendDistinct x [] = [x]

handlePacket :: Connection PeerAddress -> UnifiedIdentity -> Bool
    -> Peer -> TQueue ( Peer, PeerAddress, ServiceID, Ref, [ RawStreamReader ] ) -> [ ServiceID ]
    -> TransportHeader -> PartialStorage -> [ PartialRef ] -> IO ()
handlePacket conn identity secure peer chanSvc svcs (TransportHeader headers) pst prefs = atomically $ do
    let paddr = connAddress conn
    let server = peerServer peer
    ochannel <- connGetChannel conn
    let sidentity = idData identity
        plaintextRefs = map storedRef $ concatMap (collectStoredObjects . wrappedLoad) $ concat
            [ [ storedRef sidentity ]
            , map storedRef $ idUpdates identity
            , case ochannel of
                   ChannelOurRequest req  -> [ storedRef req ]
                   ChannelOurAccept acc _ -> [ storedRef acc ]
                   _                      -> []
            ]

    runPacketHandler secure peer conn prefs $ do
        let logd = liftSTM . writeTQueue (serverErrorLog server)
        forM_ headers $ \case
            Acknowledged dgst -> do
                liftSTM (connGetChannel conn) >>= \case
                    ChannelOurAccept acc ch | refDigest (storedRef acc) == dgst -> do
                        liftSTM $ finalizedChannel peer conn Nothing ch identity
                    _ -> return ()

            Rejected dgst -> do
                liftSTM (connGetChannel conn) >>= \case
                    ChannelOurRequest req
                        | dgst == refDigest (storedRef req)
                        , peerRequest : _ <- mapMaybe (\case TrChannelRequest d -> Just d; _ -> Nothing) headers
                        , peerRequest < dgst
                        -> return () -- Our request was rejected due to lower priority

                        | dgst == refDigest (storedRef req)
                        -> do
                            logd $ "channel request rejected by peer: " ++ show (connAddress conn)
                            liftSTM $ writeTQueue (serverIOActions server) $ liftIO $ atomically $ do
                                dropPeerAddressFrom peer (connAddress conn) []

                    _ -> do
                        logd $ "rejected by peer: " ++ show dgst
                        liftSTM $ writeTQueue (serverDataResponse server) ( peer, conn, ReceivedRejected dgst )

            DataRequest dgst
                | mbPlainRef <- find ((dgst ==) . refDigest) plaintextRefs
                , secure || isJust mbPlainRef -> do
                    -- Plaintext request may indicate the peer has restarted/changed or
                    -- otherwise lost the channel, so keep the reply plaintext as well.
                    when (not secure) keepPlaintextReply

                    mbRef <- case mbPlainRef of
                        Just ref -> return (Just ref)
                        Nothing -> liftSTM $ unsafeIOToSTM $ refFromDigest (peerStorage peer) dgst
                    case mbRef of
                        Just mref -> do
                            addHeader $ DataResponse dgst
                            addAckedBy [ Acknowledged dgst, Rejected dgst ]

                            -- TODO: MTU
                            when (secure && BL.length (lazyLoadBytes mref) > 500)
                                sendBodyAsStream

                            addBody $ mref

                        Nothing -> do
                            logd $ "missing object for data request " ++ show dgst
                            addHeader $ Rejected dgst

                | otherwise -> do
                    logd $ "unauthorized data request for " ++ show dgst
                    addHeader $ Rejected dgst

            DataResponse dgst -> if
                | Just pref <- find ((==dgst) . refDigest) prefs -> do
                    when (not secure) $ do
                        addHeader $ Acknowledged dgst
                    liftSTM $ writeTQueue (serverDataResponse server) ( peer, conn, ReceivedDataResponse pref )

                | streamNumber : _ <- lookupNewStreams headers -> do
                    streamReader <- acceptStream streamNumber
                    liftSTM $ writeTQueue (serverIOActions server) $ void $ liftIO $ forkIO $ do
                        (runExcept <$> readObjectsFromStream pst streamReader) >>= \case
                            Left err -> atomically $ writeTQueue (serverErrorLog server) $
                                "failed to receive object from stream: " <> showErebosError err
                            Right objs -> do
                                forM_ objs $ \obj -> do
                                    pref <- storeObject pst obj
                                    atomically $ writeTQueue (serverDataResponse server) ( peer, conn, ReceivedDataResponse pref )

                | otherwise -> throwError $ "mismatched data response " ++ show dgst

            AnnounceSelf dgst
                | dgst == refDigest (storedRef sidentity) -> return ()
                | otherwise -> do
                    wref <- newWaitingRef (serverTempStorage server) dgst $ handleIdentityAnnounce identity peer
                    readPeerVarP peerIdentityVar peer >>= \case
                        PeerIdentityUnknown idwait -> do
                            addHeader $ AnnounceSelf $ refDigest $ storedRef $ idData identity
                            writePeerVarP peerIdentityVar peer $ PeerIdentityRef wref idwait
                            liftSTM $ writeTChan (serverChanPeer $ peerServer peer) peer
                        _ -> return ()

            AnnounceUpdate dgst -> do
                readPeerVarP peerIdentityVar peer >>= \case
                    PeerIdentityFull _ -> do
                        void $ newWaitingRef (serverTempStorage server) dgst $ handleIdentityUpdate peer
                    _ -> return ()

            TrChannelRequest dgst -> do
                let process mbour mbst = do
                        addHeader $ Acknowledged dgst
                        st <- case mbst of
                            Just st -> return st
                            Nothing -> liftSTM $ unsafeIOToSTM $ deriveEphemeralStorage $ serverTempStorage server
                        wref <- newWaitingRef st dgst $ handleChannelRequest peer conn identity
                        liftSTM $ connSetChannel conn $ ChannelPeerRequest mbour wref
                    reject = addHeader $ Rejected dgst

                liftSTM (connGetChannel conn) >>= \case
                    ChannelNone {} -> return ()
                    ChannelCookieWait {} -> return ()
                    ChannelCookieReceived {} -> process Nothing Nothing
                    ChannelCookieConfirmed {} -> process Nothing Nothing
                    ChannelOurRequest our
                        | dgst < refDigest (storedRef our) -> do
                            process (Just our) (Just $ storedStorage our)
                        | otherwise -> do
                            -- Reject peer channel request with lower priority
                            addHeader $ TrChannelRequest $ refDigest $ storedRef our
                            reject
                    ChannelPeerRequest mbour prev
                        | dgst == wrDigest prev -> addHeader $ Acknowledged dgst
                        | otherwise -> process mbour (Just $ wrefStorage prev)
                    ChannelOurAccept acc _
                        | dgst == refDigest (storedRef (caRequest (fromSigned acc)))
                        -> do -- already accepted request
                            addHeader $ Acknowledged dgst
                        | otherwise
                        -> reject
                    ChannelEstablished {} -> process Nothing Nothing
                    ChannelClosed {} -> return ()

            TrChannelAccept dgst -> do
                let process st = do
                        handleChannelAccept st identity $ partialRefFromDigest pst dgst
                    reject = addHeader $ Rejected dgst
                liftSTM (connGetChannel conn) >>= \case
                    ChannelNone {} -> reject
                    ChannelCookieWait {} -> reject
                    ChannelCookieReceived {} -> reject
                    ChannelCookieConfirmed {} -> reject
                    ChannelOurRequest req -> process (storedStorage req)
                    ChannelPeerRequest _ wr -> process (wrefStorage wr)
                    ChannelOurAccept _ _ -> reject
                    ChannelEstablished dgst' _
                        | Just dgst == dgst' -> addHeader $ Acknowledged dgst
                        | otherwise -> reject
                    ChannelClosed {} -> return ()

            ServiceType _ -> return ()
            ServiceRef dgst
                | not secure -> throwError $ "service packet without secure channel"
                | Just svc <- lookupServiceType headers -> if
                    | svc `elem` svcs -> do
                        if dgst `elem` map refDigest prefs || True {- TODO: used by Message service to confirm receive -}
                          then do
                            streamReaders <- mapM acceptStream $ lookupNewStreams headers
                            void $ newWaitingRef (serverTempStorage server) dgst $ \ref ->
                               liftIO $ atomically $ writeTQueue chanSvc ( peer, paddr, svc, ref, streamReaders )
                          else throwError $ "missing service object " ++ show dgst
                    | otherwise -> addHeader $ Rejected dgst
                | otherwise -> throwError $ "service ref without type"

            _ -> return ()


withPeerIdentity :: MonadIO m => Peer -> (UnifiedIdentity -> ExceptT ErebosError IO ()) -> m ()
withPeerIdentity peer act = liftIO $ atomically $ withPeerIdentitySTM peer act

withPeerIdentitySTM :: Peer -> (UnifiedIdentity -> ExceptT ErebosError IO ()) -> STM ()
withPeerIdentitySTM peer act = readPeerVar peerIdentityVar peer >>= \case
    PeerIdentityUnknown tvar -> modifyTVar' tvar (act :)
    PeerIdentityRef _ tvar -> modifyTVar' tvar (act :)
    PeerIdentityFull idt -> writeTQueue (serverIOActions $ peerServer peer) (act idt)


setupChannel :: UnifiedIdentity -> Peer -> Connection PeerAddress -> UnifiedIdentity -> WaitingRefCallback
setupChannel identity peer conn upid = do
    st <- liftIO $ deriveEphemeralStorage $ peerStorage peer
    req <- flip runReaderT st $ createChannelRequest identity upid
    let reqref = refDigest $ storedRef req
    let hitems =
            [ TrChannelRequest reqref
            , AnnounceSelf $ refDigest $ storedRef $ idData identity
            ]
    let sendChannelRequest = do
            sendToConnPlain conn [ Acknowledged reqref, Rejected reqref ] $
                TransportPacket (TransportHeader hitems) [ storedRef req ]
            connSetChannel conn $ ChannelOurRequest req
    liftIO $ atomically $ do
        connGetChannel conn >>= \case
            ChannelCookieReceived -> sendChannelRequest
            ChannelCookieConfirmed -> sendChannelRequest
            _ -> return ()

handleChannelRequest :: Peer -> Connection PeerAddress -> UnifiedIdentity -> Ref -> WaitingRefCallback
handleChannelRequest peer conn identity req = do
    withPeerIdentity peer $ \upid -> do
        liftIO (atomically $ connGetChannel conn) >>= \case
            ChannelPeerRequest _ wr | wrefDigest wr == refDigest req -> do
                ( acc, ch ) <- flip runReaderT (wrefStorage wr) $ do
                    acceptChannelRequest identity upid (wrappedLoad req)
                        `onErrorInternal` liftIO (atomically $ dropPeerAddressFrom peer (connAddress conn) [ Rejected (refDigest req) ])
                liftIO $ atomically $ do
                    connGetChannel conn >>= \case
                        ChannelPeerRequest _ wr' | wrefDigest wr' == refDigest req -> do
                            connSetChannel conn $ ChannelOurAccept acc ch
                            let accref = refDigest $ storedRef acc
                                header = TrChannelAccept accref
                                ackedBy = [ Acknowledged accref, Rejected accref ]
                            sendToConnPlain conn ackedBy $ TransportPacket (TransportHeader [header]) $ concat
                                [ [ storedRef $ acc ]
                                , [ storedRef $ signedData $ fromStored acc ]
                                , [ storedRef $ caKey $ fromStored $ signedData $ fromStored acc ]
                                , map storedRef $ signedSignature $ fromStored acc
                                ]
                        _ -> writeTQueue (serverErrorLog $ peerServer peer) $ "unexpected channel request"
            _ -> liftIO $ atomically $ writeTQueue (serverErrorLog $ peerServer peer) $ "unexpected channel request"

handleChannelAccept :: Storage -> UnifiedIdentity -> PartialRef -> PacketHandler ()
handleChannelAccept st identity accref = do
    peer <- gets phPeer
    conn <- gets phConnection
    liftSTM $ writeTQueue (serverIOActions $ peerServer peer) $ do
        withPeerIdentity peer $ \upid -> do
            copyRef st accref >>= \case
                Right accref' -> do
                    let acc = wrappedLoad accref'
                    ch <- acceptedChannel identity upid acc
                        `onErrorInternal` liftIO (atomically $ dropPeerAddressFrom peer (connAddress conn) [])
                    liftIO $ atomically $ do
                        let process req
                                | req == caRequest (fromSigned acc) = do
                                    sendToConnS conn [] $ TransportPacket (TransportHeader [ Acknowledged $ refDigest accref ]) []
                                    finalizedChannel peer conn (Just $ refDigest accref) ch identity
                                | otherwise = return ()
                        connGetChannel conn >>= \case
                            ChannelOurRequest req -> process req
                            ChannelPeerRequest (Just req) _ -> process req
                            _ -> return ()

                Left dgst -> throwOtherError $ "missing accept data " ++ BC.unpack (showRefDigest dgst)


finalizedChannel :: Peer -> Connection PeerAddress -> Maybe RefDigest -> Channel -> UnifiedIdentity -> STM ()
finalizedChannel peer@Peer { peerServer_ = Server {..} } conn accref ch self = do
    connGetChannel conn >>= \case
        ChannelEstablished _ ch' | chKey ch' == chKey ch -> do
            -- previously accepted channel
            return ()

        _ -> do
            connSetChannel conn $ ChannelEstablished accref ch
            readPeerVar peerState peer >>= \case
                PeerInit a as packets -> do
                    writeTQueue serverErrorLog $ "unexpected PeerInit state in finalizedChannel"
                    writeFlowBulk (connData conn) $ reverse packets
                    writePeerVar peerState peer $ PeerConnected conn [] (filter (/= connAddress conn) (a : as))
                PeerConnecting c cs as packets -> do
                    writeFlowBulk (connData conn) $ reverse $ map toSecurityRequirement packets
                    writePeerVar peerState peer $ PeerConnected conn (filter (/= conn) (c : cs)) as
                PeerConnected {} -> do
                    return ()
                PeerDropped {} -> do
                    return ()

            -- Identity update
            writeTQueue serverIOActions $ liftIO $ atomically $ do
                let selfRef = refDigest $ storedRef $ idExtData $ self
                    updateRefs = selfRef : map (refDigest . storedRef) (idUpdates self)
                    ackedBy = concat [[ Acknowledged r, Rejected r, DataRequest r ] | r <- updateRefs ]
                sendToConnS conn ackedBy $ flip TransportPacket [] $ TransportHeader $ map AnnounceUpdate updateRefs

            -- Notify services about new peer
            withPeerIdentitySTM peer $ \_ -> do
                liftIO $ atomically $ do
                    notifyServicesOfPeer True peer


handleIdentityAnnounce :: UnifiedIdentity -> Peer -> Ref -> WaitingRefCallback
handleIdentityAnnounce self peer ref = liftIO $ atomically $ do
    let validateAndUpdate upds act = case validateIdentity $ wrappedLoad ref of
            Just pid' -> do
                let pid = fromMaybe pid' $ toUnifiedIdentity (updateIdentity upds pid')
                let hasSameIdentity p
                        | peerData p == peerData peer =
                            return False
                        | otherwise = do
                            readPeerVar peerIdentityVar p >>= return . \case
                                PeerIdentityFull ppid -> ppid `sameIdentity` pid
                                _ -> False
                ps <- readTVar (serverPeers (peerServer peer))
                findM hasSameIdentity ps >>= \case
                    Just peer' -> do
                        mergePeerWith peer' peer
                    Nothing -> do
                        writePeerVar peerIdentityVar peer $ PeerIdentityFull pid
                        writeTChan (serverChanPeer $ peerServer peer) peer
                act pid
                readPeerVar peerState peer >>= \case
                    PeerConnecting c cs _ _ -> forM_ (c : cs) $ \conn -> do
                        writeTQueue (serverIOActions $ peerServer peer) $ do
                            setupChannel self peer conn pid
                    PeerConnected c cs _ -> forM_ (c : cs) $ \conn -> do
                        writeTQueue (serverIOActions $ peerServer peer) $ do
                            setupChannel self peer conn pid
                    _ -> return ()
            Nothing -> return ()

    readPeerVar peerIdentityVar peer >>= \case
        PeerIdentityRef wref wact
            | wrDigest wref == refDigest ref
            -> validateAndUpdate [] $ \pid -> do
                mapM_ (writeTQueue (serverIOActions $ peerServer peer) . ($ pid)) .
                    reverse =<< readTVar wact

        PeerIdentityFull pid
            | idData pid `precedes` wrappedLoad ref
            -> validateAndUpdate (idUpdates pid) $ \_ -> do
                notifyServicesOfPeer False peer

        _ -> return ()

handleIdentityUpdate :: Peer -> Ref -> WaitingRefCallback
handleIdentityUpdate peer ref = liftIO $ atomically $ do
    pidentity <- readPeerVar peerIdentityVar peer
    if  | PeerIdentityFull pid <- pidentity
        , Just pid' <- toUnifiedIdentity $ updateIdentity [wrappedLoad ref] pid
        -> do
            writePeerVar peerIdentityVar peer $ PeerIdentityFull pid'
            writeTChan (serverChanPeer $ peerServer peer) peer
            when (pid /= pid') $ do
                notifyServicesOfPeer False peer

        | otherwise -> return ()

notifyServicesOfPeer :: Bool -> Peer -> STM ()
notifyServicesOfPeer new peer@Peer { peerServer_ = Server {..} } = do
    writeTQueue serverIOActions $ do
        paddr <- getPeerAddress peer
        forM_ serverServices $ \service@(SomeService _ attrs) ->
            runPeerServiceOn (Just ( service, attrs )) [] paddr peer $
                if new then serviceNewPeer else serviceUpdatedPeer


receivedFromCustomAddress :: PeerAddressType addr => Server -> addr -> ByteString -> IO ()
receivedFromCustomAddress Server {..} addr msg = do
    writeFlowIO serverRawPath ( CustomPeerAddress addr, msg )

mkPeer :: Server -> PeerAddress -> [ PeerAddress ] -> STM Peer
mkPeer peerServer_ paddr paddrs = do
    peerState <- newTVar (PeerInit paddr paddrs [])
    peerIdentityVar <- newTVar . PeerIdentityUnknown =<< newTVar []
    peerServiceState <- newTMVar M.empty
    peerWaitingRefs <- newTMVar []
    peerData <- newTVar PeerData {..}
    return Peer {..}

serverPeer :: Server -> SockAddr -> IO Peer
serverPeer server paddr = serverPeer' server (DatagramAddress paddr) []

serverPeerCustom :: PeerAddressType addr => Server -> addr -> IO Peer
serverPeerCustom server addr = serverPeer' server (CustomPeerAddress addr) []

serverPeerMultiaddr :: Server -> PeerAddress -> [ PeerAddress ] -> IO Peer
serverPeerMultiaddr = serverPeer'

serverPeer' :: Server -> PeerAddress -> [ PeerAddress ] -> IO Peer
serverPeer' server paddr paddrs = atomically $ do
    let paddr' = mapToIPv6 paddr
        paddrs' = map mapToIPv6 paddrs
    readTVar (serverPeers server) >>= \pvalue -> do
        findM (peerHasAddress paddr') pvalue >>= \case
            Just peer -> return peer
            Nothing -> do
                peer <- mkPeer server paddr' paddrs'
                writeTVar (serverPeers server) $ peer : pvalue
                writeFlow (serverControlFlow server) (RequestConnection paddr')
                return peer
  where
    mapToIPv6 = \case
        (DatagramAddress saddr) -> DatagramAddress $ mapSockAddrToIPv6 saddr
        pa -> pa

findPeer :: Server -> (Peer -> IO Bool) -> IO (Maybe Peer)
findPeer server test = helper =<< atomically (readTVar (serverPeers server))
  where
    helper (p : ps) = test p >>= \case True  -> return (Just p)
                                       False -> helper ps
    helper []       = return Nothing

dropPeer :: MonadIO m => Peer -> m ()
dropPeer = liftIO . atomically . dropPeerSTM []

dropPeerSTM :: [ TransportHeaderItem ] -> Peer -> STM ()
dropPeerSTM headers peer = do
    readPeerVar peerState peer >>= \case
        PeerInit a _ _ -> do
            writePeerVar peerState peer $ PeerDropped a
        PeerConnecting c cs _ _ -> do
            mapM_ (connClose headers) (c : cs)
            writeTChan (serverChanPeer $ peerServer peer) peer
            notifyServicesOfPeer False peer
            writePeerVar peerState peer $ PeerDropped (connAddress c)
        PeerConnected c cs _ -> do
            mapM_ (connClose headers) (c : cs)
            writeTChan (serverChanPeer $ peerServer peer) peer
            notifyServicesOfPeer False peer
            writePeerVar peerState peer $ PeerDropped (connAddress c)
        PeerDropped {} -> do
            return ()
    modifyTVar' (serverPeers $ peerServer peer) $ filter (/= peer)

dropPeerAddress :: MonadIO m => Server -> PeerAddress -> m ()
dropPeerAddress server paddr = liftIO $ atomically $ do
    pvalue <- readTVar (serverPeers server)
    forM_ pvalue $ \peer -> dropPeerAddressFrom peer paddr []

dropPeerAddressFrom :: Peer -> PeerAddress -> [ TransportHeaderItem ] -> STM ()
dropPeerAddressFrom peer paddr headers = do
    readPeerVar peerState peer >>= \case
        PeerInit a as packets
            | a == paddr, a' : as' <- as
            -> do
                writePeerVar peerState peer $ PeerInit a' as' packets
                writeFlow (serverControlFlow (peerServer peer)) (RequestConnection a')
                writeTChan (serverChanPeer (peerServer peer)) peer

            | a == paddr, [] <- as
            -> dropPeerSTM headers peer

            | paddr `elem` as
            -> writePeerVar peerState peer $ PeerInit a (filter (/= paddr) as) packets

            | otherwise
            -> return ()

        PeerConnecting c cs addrs packets
            | connAddress c == paddr
            , c' : cs' <- cs
            -> do
                connClose headers c
                writePeerVar peerState peer $ PeerConnecting c' cs' addrs packets
                writeTChan (serverChanPeer (peerServer peer)) peer

            | connAddress c == paddr
            , a' : as' <- addrs
            -> do
                connClose headers c
                writePeerVar peerState peer $ PeerInit a' as' (map toSecurityRequirement packets)
                writeFlow (serverControlFlow (peerServer peer)) (RequestConnection a')

            | connAddress c == paddr
            -> dropPeerSTM headers peer

            | ( dropped@(_ : _), keep ) <- partition ((paddr ==) . connAddress) cs
            -> do
                mapM_ (connClose headers) dropped
                writePeerVar peerState peer $ PeerConnecting c keep addrs packets

            | otherwise
            -> return ()

        PeerConnected c cs addrs
            | connAddress c == paddr
            , c' : cs' <- cs
            -> do
                connClose headers c
                let hasChannel cc =
                        connGetChannel cc >>= return . \case
                            ChannelEstablished {} -> True
                            _ -> False
                findM hasChannel cs >>= \case
                    Just cc' -> do
                        writePeerVar peerState peer $ PeerConnected cc' (filter (cc' /=) cs) addrs
                    Nothing -> do
                        writePeerVar peerState peer $ PeerConnecting c' cs' addrs []
                writeTChan (serverChanPeer (peerServer peer)) peer

            | connAddress c == paddr
            , a' : as' <- addrs
            -> do
                connClose headers c
                writePeerVar peerState peer $ PeerInit a' as' []
                writeFlow (serverControlFlow (peerServer peer)) (RequestConnection a')

            | connAddress c == paddr
            -> dropPeerSTM headers peer

            | ( dropped@(_ : _), keep ) <- partition ((paddr ==) . connAddress) cs
            -> do
                mapM_ (connClose headers) dropped
                writePeerVar peerState peer $ PeerConnected c keep addrs

            | otherwise
            -> return ()

        PeerDropped {}
            -> return ()

isPeerDropped :: MonadIO m => Peer -> m Bool
isPeerDropped peer = liftIO $ atomically $ readPeerVar peerState peer >>= \case
    PeerDropped {} -> return True
    _              -> return False

sendToPeer :: (Service s, MonadIO m) => Peer -> s -> m ()
sendToPeer peer = sendManyToPeer peer . (: [])

sendManyToPeer :: (Service s, MonadIO m) => Peer -> [ s ] -> m ()
sendManyToPeer peer = sendToPeerList peer . map (\part -> ServiceReply (Left part) True)

sendToPeerStored :: (Service s, MonadIO m) => Peer -> Stored s -> m ()
sendToPeerStored peer = sendManyToPeerStored peer . (: [])

sendManyToPeerStored :: (Service s, MonadIO m) => Peer -> [ Stored s ] -> m ()
sendManyToPeerStored peer = sendToPeerList peer . map (\part -> ServiceReply (Right part) True)

sendToPeerList :: (Service s, MonadIO m) => Peer -> [ ServiceReply s ] -> m ()
sendToPeerList peer parts = do
    let st = peerStorage peer
    res <- runExceptT $ do
        srefs <- liftIO $ fmap catMaybes $ forM parts $ \case
            ServiceReply (Left x) use -> Just . (,use) <$> store st x
            ServiceReply (Right sx) use -> return $ Just (storedRef sx, use)
            _ -> return Nothing

        streamHeaders <- concat <$> do
            (liftEither =<<) $ liftIO $ atomically $ runExceptT $ do
                forM parts $ \case
                    ServiceOpenStream cb -> do
                        conn <- lift (readPeerVar peerState peer) >>= \case
                            PeerConnected conn _ _ -> return conn
                            _                      -> throwError "can't open stream without established connection"
                        (hdr, writer, handler) <- liftEither =<< lift (connAddWriteStream conn)

                        lift $ writeTQueue (serverIOActions (peerServer peer)) $ do
                            liftIO $ forkServerThread (peerServer peer) "service-stream-writer" handler
                        return [ ( hdr, cb writer ) ]
                    _ -> return []
        liftIO $ sequence_ $ map snd streamHeaders

        liftIO $ forM_ parts $ \case
            ServiceFinally act -> act
            _ -> return ()

        let dgsts = map (refDigest . fst) srefs
        let content = map fst $ filter (\(ref, use) -> use && BL.length (lazyLoadBytes ref) < 500) srefs -- TODO: MTU
            header = TransportHeader $ concat
                [ [ ServiceType (serviceID $ head parts) ]
                , map ServiceRef dgsts
                , map fst streamHeaders
                ]
            packet = TransportPacket header content
            ackedBy = concat [[ Acknowledged r, Rejected r, DataRequest r ] | r <- dgsts ]
        liftIO $ atomically $ sendToPeerS peer ackedBy packet

    case res of
        Right () -> return ()
        Left err -> liftIO $ do
            paddr <- getPeerAddress peer
            atomically $ writeTQueue (serverErrorLog $ peerServer peer) $
                "failed to prepare packet to " <> show paddr <> ": " <> err

sendToPeerS' :: SecurityRequirement -> Peer -> [ TransportHeaderItem ] -> TransportPacket Ref -> STM ()
sendToPeerS' secure peer ackedBy packet = do
    readPeerVar peerState peer >>= \case
        PeerInit a as xs -> writePeerVar peerState peer $ PeerInit a as $ ( secure, packet, ackedBy ) : xs
        PeerConnecting c cs as xs
            | secure <= PlaintextAllowed -> sendToConnS' secure c ackedBy packet
            | otherwise -> writePeerVar peerState peer $ PeerConnecting c cs as $ ( EncryptedOnly', packet, ackedBy ) : xs
        PeerConnected conn _ _ -> sendToConnS' secure conn ackedBy packet
        PeerDropped {} -> return ()

sendToConnS' :: SecurityRequirement -> Connection PeerAddress -> [ TransportHeaderItem ] -> TransportPacket Ref -> STM ()
sendToConnS' secure conn ackedBy packet = do
    connGetChannel conn >>= \case
        ChannelClosed -> return ()
        _ -> writeFlow (connData conn) ( secure, packet, ackedBy )

sendToPeerS :: Peer -> [ TransportHeaderItem ] -> TransportPacket Ref -> STM ()
sendToPeerS = sendToPeerS' EncryptedOnly

sendToConnS :: Connection PeerAddress -> [ TransportHeaderItem ] -> TransportPacket Ref -> STM ()
sendToConnS = sendToConnS' EncryptedOnly

sendToConnPlain :: Connection PeerAddress -> [ TransportHeaderItem ] -> TransportPacket Ref -> STM ()
sendToConnPlain = sendToConnS' PlaintextAllowed

sendToPeerWith :: forall s m e. (Service s, MonadIO m, MonadError e m, FromErebosError e) => Peer -> (ServiceState s -> ExceptT ErebosError IO (Maybe s, ServiceState s)) -> m ()
sendToPeerWith peer fobj = do
    let sproxy = Proxy @s
        sid = serviceID sproxy
    res <- liftIO $ mask $ \restore -> do
        svcs <- atomically $ takePeerVar peerServiceState peer
        ( svcs', res ) <- (`onException` atomically (putPeerVar peerServiceState peer svcs)) $ restore $ do
            runExceptT (fobj $ fromMaybe (emptyServiceState sproxy) $ fromServiceState sproxy =<< M.lookup sid svcs) >>= \case
                Right ( obj, s' ) -> return ( M.insert sid (SomeServiceState sproxy s') svcs, Right obj )
                Left err -> return $ ( svcs, Left err )
        atomically $ putPeerVar peerServiceState peer svcs'
        return res

    case res of
         Right (Just obj) -> sendToPeer peer obj
         Right Nothing -> return ()
         Left err -> throwError $ fromErebosError err


lookupService :: forall s proxy. Service s => proxy s -> [SomeService] -> Maybe (SomeService, ServiceAttributes s)
lookupService proxy (service@(SomeService (_ :: Proxy t) attr) : rest)
    | Just (Refl :: s :~: t) <- eqT = Just (service, attr)
    | otherwise = lookupService proxy rest
lookupService _ [] = Nothing

runPeerService :: forall s m. (Service s, MonadIO m) => Peer -> ServiceHandler s () -> m ()
runPeerService peer handler = do
    paddr <- getPeerAddress peer
    runPeerServiceOn Nothing [] paddr peer handler

runPeerServiceOn :: forall s m. (Service s, MonadIO m) => Maybe ( SomeService, ServiceAttributes s ) -> [ RawStreamReader ] -> PeerAddress -> Peer -> ServiceHandler s () -> m ()
runPeerServiceOn mbservice newStreams paddr peer handler = liftIO $ do
    let proxy = Proxy @s
        svc = serviceID proxy
    case mbservice `mplus` lookupService proxy (serverServices server) of
        Just (service, attr) ->
            atomically (readPeerVar peerIdentityVar peer) >>= \case
                PeerIdentityFull peerId -> withServiceStates $ \( global, svcs ) -> do
                    case (fromMaybe (someServiceEmptyState service) $ M.lookup svc svcs,
                            fromMaybe (someServiceEmptyGlobalState service) $ M.lookup svc global) of
                        ((SomeServiceState (_ :: Proxy ps) ps),
                                (SomeServiceGlobalState (_ :: Proxy gs) gs)) -> do
                            Just (Refl :: s :~: ps) <- return $ eqT
                            Just (Refl :: s :~: gs) <- return $ eqT

                            let inp = ServiceInput
                                    { svcAttributes = attr
                                    , svcPeer = peer
                                    , svcPeerAddress = paddr
                                    , svcPeerIdentity = peerId
                                    , svcServer = server
                                    , svcPrintOp = atomically . logd
                                    , svcNewStreams = newStreams
                                    }
                            modifyMVar (serverCurrentHead server) $ \ph -> do
                                reloadHead ph >>= \case
                                    Nothing -> atomically $ do
                                        logd $ "current head deleted"
                                        return ( ph, ( global, svcs ) )
                                    Just h -> do
                                        ( rsp, ( s', gs', h' ) ) <- runServiceHandler h inp ps gs handler
                                        moveKeys (peerStorage peer) (serverStorage server)
                                        when (not (null rsp)) $ do
                                            sendToPeerList peer rsp
                                        return ( h',
                                            ( M.insert svc (SomeServiceGlobalState proxy gs') global
                                            , M.insert svc (SomeServiceState proxy s') svcs
                                            ) )
                _ -> do
                    atomically $ logd $ "can't run service " <> show (toUUID svc) <> " handler on peer with incomplete identity " ++ show paddr

        _ -> atomically $ do
            logd $ "unhandled service '" ++ show (toUUID svc) ++ "'"

  where
    server = peerServer peer
    logd = writeTQueue (serverErrorLog server)

    takeServiceStates = do
        atomically $ (,)
            <$> takeTMVar (serverServiceStates server)
            <*> takePeerVar peerServiceState peer

    putServiceStates ( global, svcs ) = do
        atomically $ do
            putPeerVar peerServiceState peer svcs
            putTMVar (serverServiceStates server) global

    withServiceStates act = mask $ \restore -> do
        states <- takeServiceStates
        states' <- restore (act states) `onException` putServiceStates states
        putServiceStates states'

modifyServiceGlobalState
    :: forall s a m e proxy. (Service s, MonadIO m, MonadError e m, FromErebosError e)
    => Server -> proxy s
    -> (ServiceGlobalState s -> ( ServiceGlobalState s, a ))
    -> m a
modifyServiceGlobalState server proxy f = do
    let svc = serviceID proxy
    case lookupService proxy (serverServices server) of
        Just ( service, _ ) -> do
            liftIO $ atomically $ do
                global <- takeTMVar (serverServiceStates server)
                ( global', res ) <- case fromMaybe (someServiceEmptyGlobalState service) $ M.lookup svc global of
                    SomeServiceGlobalState (_ :: Proxy gs) gs -> do
                        (Refl :: s :~: gs) <- return $ fromMaybe (error "service ID mismatch in global map") eqT
                        let ( gs', res ) = f gs
                        return ( M.insert svc (SomeServiceGlobalState (Proxy @s) gs') global, res )
                putTMVar (serverServiceStates server) global'
                return res
        Nothing -> do
            throwErebosError $ UnhandledService svc


requestDataFromPeer :: MonadIO m => Peer -> RefDigest -> Word64 -> (DataRequestResult -> ExceptT ErebosError IO ()) -> m ()
requestDataFromPeer peer dgst bound callback = do
    let Server {..} = peerServer peer
    liftIO $ atomically $ do
        readPeerVar peerState peer >>= \case
            PeerConnected conn _ _ -> do
                void $ newWaitingRefSTM serverTempStorage peer conn [] dgst bound callback
            _ -> do
                writeTQueue serverErrorLog $ "can't request data without connection"
                writeTQueue serverIOActions $ callback DataRequestFailed


-- Control.Monad.Except.onError is available only since mtl-2.3.2
onErrorInternal :: MonadError e m => m a -> m b -> m a
onErrorInternal act err = act `catchError` \e -> err >> throwError e

#ifdef ENABLE_SOCKETS

foreign import ccall unsafe "Network/ifaddrs.h erebos_join_multicast" cJoinMulticast :: CInt -> Ptr CSize -> IO (Ptr Word32)
foreign import ccall unsafe "Network/ifaddrs.h erebos_local_addresses" cLocalAddresses :: Ptr CSize -> IO (Ptr InetAddress)
foreign import ccall unsafe "Network/ifaddrs.h erebos_broadcast_addresses" cBroadcastAddresses :: IO (Ptr Word32)
foreign import ccall unsafe "stdlib.h free" cFree :: Ptr a -> IO ()

joinMulticast :: Socket -> IO [ Word32 ]
joinMulticast sock =
    withFdSocket sock $ \fd ->
    alloca $ \pcount -> do
        ptr <- cJoinMulticast fd pcount
        if ptr == nullPtr
          then do
            return []
          else do
            count <- fromIntegral <$> peek pcount
            res <- forM [ 0 .. count - 1 ] $ \i ->
                peekElemOff ptr i
            cFree ptr
            return res

#endif

getServerAddresses :: Server -> IO [ SockAddr ]
getServerAddresses Server {..} = do
#ifdef ENABLE_SOCKETS
    tryReadMVar serverSocket >>= \case
        Just sock -> do
            getSocketName sock >>= \case
                SockAddrInet6 port _ _ _ -> do
                    alloca $ \pcount -> do
                        ptr <- cLocalAddresses pcount
                        if ptr == nullPtr
                          then do
                            return []
                          else do
                            count <- fromIntegral <$> peek pcount
                            res <- peekArray count ptr
                            cFree ptr
                            return $ map (inetToSockAddr . (, port )) res
                _ -> return []
        Nothing -> return []
#else
    return []
#endif

#ifdef ENABLE_SOCKETS
getBroadcastAddresses :: PortNumber -> IO [SockAddr]
getBroadcastAddresses port = do
    ptr <- cBroadcastAddresses
    let parse i = do
            w <- peekElemOff ptr i
            if w == 0 then return []
                      else (SockAddrInet port w:) <$> parse (i + 1)
    if ptr == nullPtr
      then return []
      else do
        addrs <- parse 0
        cFree ptr
        return addrs

#endif
