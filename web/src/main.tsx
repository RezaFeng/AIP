import '@fontsource-variable/inter';
import '@fontsource-variable/noto-sans-sc';
import { createRoot } from 'react-dom/client';
import { App } from './app/App';
import './styles/global.css';

createRoot(document.getElementById('root')!).render(<App />);
